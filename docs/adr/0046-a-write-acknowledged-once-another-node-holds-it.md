# 0046. A write acknowledged once another node holds it

- Status: accepted (2026-11-30), built in `0.12` (the first build of
  section 3, as the amendments of 2026-12-01 cut it): a class opts in with
  `writes = "peer-held"`; a holder that names a witness again, in `0.13`
  (amendment of 2026-12-07); a store's sweep of bytes no owner lands, in
  `0.15` (amendment of 2026-12-12), in steps and on every segment in
  `0.16` (amendment of 2026-12-15), and by the ownership record in
  `0.18.1` (amendment of 2026-12-23); a witness that starts the takeover of
  an actor whose owner is gone, in `0.19.1` (amendment of 2026-12-25).
  **Measured first, designed
  second.** Measured on 2026-11-28 (section 2): both conditions are met,
  and the answer is to build in `0.12`. Section 1 was written before the
  run. Statements marked
  *(inferred)* were not read in the code.
- Milestone: `0.10.0` for the measurement and this record; the build in
  `0.12`
- Follows: [ADR 0007](0007-replication-protocol.md) (replication),
  [ADR 0020](0020-one-lease-per-node.md) (ownership records),
  [ADR 0034](0034-batched-plain-writes.md) (write modes per class),
  [ADR 0035](0035-a-recorded-head-on-hand-over.md) (the recorded head),
  [ADR 0043](0043-rolling-upgrades.md) (gates),
  [ADR 0044](0044-traces.md) (the spans measured here), and
  [What saved means](../what-saved-means.md)

## Context

In a cluster, `exec-durable` returns once the write has reached the
bucket while the node still holds the actor (What saved means, "Know
where the durable copy lives"). That is the **strict acknowledgement**:
its latency is a bucket write's, and its tail is the bucket's tail.

A second node is usually much closer than the bucket. A write could be
acknowledged once another node has it on disk, and reach the bucket a
moment later. That is a weaker promise bought for speed, with a new
failure case (two nodes lost together) and a new step in every
takeover. The roadmap makes it conditional on measuring. This record
fixes the measurement and its threshold, then says what would be built,
so that the numbers decide between a design that exists and not
building.

## 1. The measurement, written before the run

**What is compared.** For one durable write:

- **Strict:** the duration of the `bucket` span of the upload that the
  acknowledgement waits for (`crates/wasmkeep-server/src/traces.rs:593`
  on; spans named `bucket`, ADR 0044).
- **Peer-held, estimated:** a round trip between two nodes on the
  cluster port, plus the time the peer needs to put the bytes on disk.
  - The round trip is taken from `hop` spans (`traces.rs:460`), but a
    `hop` span is not one: it lasts until the peer's answer, so a
    forward's or a call's includes the whole event the peer ran. The
    figure used is, per trace, **the `hop` span's duration less the
    receiving node's own span for that request**, which leaves the
    signing, the connection, the two transfers and the checks on
    arrival. Only hops whose receiver's span is in the same trace are
    counted *(inferred: that the receiver's span is a child of the hop
    and can be paired by its parent id was not read; if it cannot, the
    cells add a hop that runs no guest, a take answered "already
    held", at a fixed rate)*.
  - No span measures the disk today, so it is measured on its own: one
    hour of 4 KiB appends, each followed by an fsync, on each node's
    data disk, with nothing else running.

The estimate for a percentile is the sum of the two parts at that
percentile. Adding percentiles overstates the sum, on purpose: the
estimate must not flatter the feature.

**Cells.** Two, on three nodes and a real bucket:

- the exit cell of the release (4,500 clients at 10 messages/s, default
  placement, 900 s hold);
- a counter cell: one actor per client, each request one
  `exec-durable`, at a rate the cluster holds without queueing, 900 s.

Traces on, in both. The cells are run for this record, in the
release's measurement session, before its other cells. The exit cell with
traces on at the default ratio is also ADR 0044's load leg.

**Samples.** At least 10,000 `bucket` spans of durable uploads (chosen
by the span's `operation` and `family` attributes, `traces.rs:596` to
598) and 10,000 paired `hop` spans per cell, at a sampling ratio fixed before the hold
and written beside the result. If a cell cannot reach 10,000 at the
default ratio in 900 s, the ratio is raised for that cell and the
overhead of the higher ratio is reported; the hold is not lengthened.

**Valid only on an ordinary bucket.** A bucket probe (small writes with
no load) runs through each hold. A hold counts when at most 2.5 % of the
probe's writes take over 1 s and its p90 is at most 600 ms. A hold
outside that is repeated once; the bucket's bad hours are exactly when
the feature looks best, and the decision is not taken on them.

**Threshold.** Build only if, **in both cells**, the peer-held estimate
is at most half the strict acknowledgement at p50 **and** at p99.

**Second condition, on what it would buy.** In the exit cell, the
strict acknowledgement's p99 must be at least a third of the delivery
p99. If the room's delivery tail is not made of durable uploads, halving
them does not move the number a user sees, and the answer is no
whatever the first threshold says.

**The answer** is one of: build in `0.12`; do not build, and say what
would change that (a slower bucket class, another workload); not
decided, with what was not valid.

## 2. Results

**Run on 2026-11-28**, on three small nodes and a real bucket in the same region.
- **Build:** WasmKeep 0.9.2, not a 0.10 build. The spans needed exist since 0.9.0, and 0.10 changes neither the durable write nor the cluster hop. A rule written before the run said to repeat on 0.10 if any figure landed within 20 % of a threshold; none did.
- **Sampling ratio:** 1.0 in both cells, since the default of 0.01 cannot reach 10,000 samples in 900 s. No tracing overhead could be measured: the exit cell's delivery p99 was 733 to 868 ms at 1.0, against 778 to 851 ms in an untraced hold of the same build.
- **p90:** only p50 and p99 are given below. The p90 of each span was recorded with the run.

**Fsync per node:** one hour of 4 KiB appends, each followed by an fsync, at 20 per second, so 72,000 samples per node.

| | p50 | p99 | p99.9 |
|---|---|---|---|
| slowest node | 1.18 ms | 2.34 ms | 6.13 ms |
| range over the three nodes | 1.04 to 1.18 ms | 1.97 to 2.34 ms | 3.83 to 6.13 ms |

**Bucket probe:** valid in both holds.
- Exit cell: 0.92 to 1.84 % of writes over 1 s, p90 457 to 542 ms.
- Counter cell: 1.10 to 1.65 % of writes over 1 s.

**Exit cell:** 4,500 clients at 10 messages/s (9.96 achieved), 900 s hold.
- Delivery p99 was 733 to 868 ms, with 0 failed, 0 repeats and 0 unacknowledged.
- Strict acknowledgement (bucket put): n = 4,295, p50 86.4 ms, p99 731.2 ms. The room alone: n = 1,935, p99 754 ms.
- Hop less its receiver's span: n = 164,815, all paired, p50 8.7 ms, p99 29.6 ms.
- Peer-held estimate (hop plus the slowest node's fsync): p50 9.8 ms against half of strict, 43.2 ms; p99 32.0 ms against 365.6 ms.
- Short of 10,000 strict samples even at ratio 1.0, because the room's and the pusher's writes are batched.

**Counter cell:** examples/counter built with `durable`, one actor per client, each POST one durable write, the requests rotated across the nodes.
- 90 writes/s, the highest rate held without queueing in the smokes at 29, 58 and 87.
- 80,975 acknowledged, 0 failures, values contiguous.
- Strict: n = 82,415, p50 60.7 ms, p99 764.7 ms.
- Forward hop less its receiver: n = 53,975, p50 0.7 ms, p99 2.2 ms.
- Peer-held estimate: p50 1.9 ms against 30.3 ms; p99 4.5 ms against 382.4 ms.

**First condition:** met in both cells, at p50 and at p99.

**Second condition:** met as a measurement of the exit cell. The first
build benefits the counter cell only: the room and pusher are batched
and gain nothing from it (amendment of 2026-12-01). The strict p99 of 731 ms (the room alone 754 ms) is above the delivery p99 divided by three, 244 to 289 ms. The strict p99 is 0.84 to 1.0 times the delivery p99, so the room's tail is made of durable uploads.

**The answer: build in `0.12`.**

What this does not cover:
- The estimate adds percentiles, and leaves out the witness's own queueing under failures (Not settled, 4).
- One bucket class only. A second class is measured in a later release.

## 3. The design, if it is built

### 3.1 What "holds" means

Another node, the **witness**, has the write's bytes (the LTX segment
the owner would upload) in a file of its own, fsynced, and has answered
the owner. The witness holds bytes only: it does not open the database,
run the actor or serve reads.

An acknowledgement at this level is given when the witness has
answered **and** the owner still holds the actor under a valid node
lease, as the strict one requires today.

The owner uploads to the bucket as it does now, in order, without
waiting for it before answering. When an upload lands, the owner tells
the witness, which drops what the bucket now has.

### 3.2 Who the witness is

One witness per tenure: the second-highest rendezvous weight for the
actor's address over the live nodes when the owner acquires, leaving
the owner out. It is written into the ownership record at acquisition,
so that whoever takes the actor over knows whom to ask. That is a new
version of the record.

A witness that stops answering ends the level for that tenure: the
owner falls back to the strict acknowledgement (never to less), and
picks no other witness until it acquires again (until `0.13`: amendment
of 2026-12-07). A tenure without a
live peer at acquisition has no witness and is strict throughout.

### 3.3 Takeover

A node that acquires a record naming a witness, at a new generation
G+1, before it serves:

1. asks the witness to **seal** generation G: the witness refuses any
   later append at G and returns what it holds above the bucket's head;
2. uploads that tail to the bucket, in order, as the old owner would
   have;
3. restores from the bucket, as today.

Sealing is what makes a lapsed owner safe. A write the old owner sends
after the seal is refused, so it is never acknowledged; one that
arrived before is in the sealed tail, so it is kept. The witness itself
may be the node taking over: it then seals locally.

### 3.4 What a caller may assume, and what a double failure loses

| Event | Acknowledged writes |
|---|---|
| The owner's process or machine is lost | Kept: the witness has them |
| The witness is lost | Kept: the owner uploads them; later writes are strict |
| The bucket does not answer for a while | Kept, and writes go on, up to a bound; then strict (they wait) |
| **The owner and the witness are both lost before the upload** | **Lost**, for the writes not yet in the bucket |
| A backup or an export taken in that window | Does not have them yet |

The window is the upload's delay, about one bucket write, unless the
bucket is slow. The backlog held only by the two nodes is bounded per
actor in bytes and in time; at the bound the owner waits for the
bucket.

**A takeover when the witness does not answer** is the hard case. The
record says acknowledged writes may exist that the bucket lacks. Two
choices, per class:

- **wait** (the default): the actor stays unavailable until the witness
  answers or an operator accepts the loss by a command that names the
  actor or the node;
- **proceed after a deadline**: take over from the bucket, and count the
  tenure as possibly short in a metric and the log.

The first keeps the promise and gives up availability on a double
failure; the second is today's availability with a weaker promise.
There is no third.

### 3.5 How an app asks for it

Per class, as ADR 0034's write modes are: a new value of `writes`, and a
host call's meaning does not change by itself. `exec-durable` in a
class with the new mode returns at the peer-held level; `storage.flush`
with capture-and-drain, or a class left on the default, keeps the
strict one (amendment of 2026-12-01). An app that needs the bucket for
one write in such a class asks for it by name. No call silently means less than it did.

### 3.6 Gates

Three new forms, so three rows in `upgrade::FORMATS`, all behind the
floor of **0.12** and the new capability word `witness`. Every gated
row has `since = 0.12`:

- ownership record version 3 (the witness and the tail), also requiring
  `recorded-head`;
- the manifest line for the write mode;
- the body of the witness calls (append, landed, seal), a new signed
  call body.

The third is a change between nodes that both versions must speak for
one minor version (ADR 0043, section 7). That is the case the
two-protocol-version simulation is reserved for: it is built with this
feature.

## Consequences, if built

- A durable write's latency no longer follows the bucket's tail while
  two nodes are healthy.
- One more thing can lose acknowledged data, and it is stated: two
  named nodes lost within one upload's delay.
- Every takeover of such an actor has one more round trip, and a new
  way to wait.
- Each node holds other nodes' unflushed bytes on its disk, bounded.
- It is a large change on the path to ownership: one feature of a
  release, with its own simulation and review.

## Alternatives

- **Not building it.** The default if the threshold is not met. A slow
  bucket is then handled where it is: a closer or faster bucket class,
  or batched plain writes for what may be lost.
- **Two witnesses, a majority of three.** It survives any two losses of
  three, and is a consensus protocol in all but name. Too much for what
  a second copy is meant to buy.
- **A local fsync as the acknowledgement.** One machine's disk is not a
  second copy.
- **Any peer, chosen per write.** No fixed witness means a takeover
  must ask every node, and cannot tell silence from absence.

## Amendment (2026-12-01): the backlog's bounds, and which classes use the level

Closes "Not settled" 2 and 3. The build milestone is **0.12**. Written
before the build; the numbers below are constants of the first build,
not settings. Batched classes gain nothing in this first build; the
expected benefit is limited to the counter cell. The exit cell's second
condition remains a measurement, not a benefit claimed for this build.

### The backlog's bounds

The **backlog** of an actor is what the owner has been answered for by
the witness and the bucket does not hold yet. The owner uploads it in
order, one segment at a time, as it uploads today.

A write is acknowledged at this level only while, counting its own
segment, the backlog is within both bounds:

- **4 MiB** per actor: four segments at the default segment cap of
  1 MiB;
- **2 s**: the age of the oldest segment of the backlog.

Past either, the write waits until the backlog is back within the
bounds or its own segment has landed in the bucket, whichever comes
first. A write answered after its own segment lands has the strict
acknowledgement; one answered after the backlog returns within bounds
has the peer-held acknowledgement. The level is not ended. The next
write is judged again.

Why these numbers. The run this record decides on counted a bucket as
ordinary when at most 2.5 % of its small writes took over 1 s. On such
a bucket a backlog older than 2 s can mean a slow upload, consecutive
slow uploads, or an actor that writes faster than one upload at a time
carries. These are not the conditions the level was measured for;
the honest answer then is the bucket's own latency. Four segments keeps what one actor can
put on another node's disk small; the number is a choice, not a
measurement, and the first run with the level reports how often it is
reached.

**What the bounds limit, and what they do not.** They limit how far
acknowledgements run ahead of the bucket: at most 4 MiB and 2 s of one
actor's writes are held by two nodes only. They do not limit how long
one acknowledged write stays there: an upload that started may take its
whole budget, and if it fails replication stops, the actor is given up,
and the takeover of section 3.3 carries the backlog to the bucket.

Nor do they bound how long a write that waits at them waits. It waits
for the backlog or for its own segment, behind the segments queued
before it, uploaded one at a time, with no deadline of its own (a
strict write's one upload has its budget). Under a sustained backlog it
can wait until the event's wall-clock limit: the event is then stopped
as any event past that limit is, and nothing is acknowledged. Its
segment was queued, may be held by the witness and may still land, so
replication stops and the actor is given up as after a failed upload:
the release keeps the witness as a tail, and the next tenure is strict
until the actor is released cleanly. This is the level's backpressure;
the remedy is a faster bucket or fewer writes. A deadline below the
wall clock, answered with an error of its own, would change the error,
not keep the actor (the write is committed locally and may still land);
it is left for a later release. (The tenure's level itself comes back
since `0.13`: amendment of 2026-12-07.)

**The witness has a bound of its own.** A node holds at most 256 MiB
of other nodes' backlogs, the size of its own budget of uploads in
flight, shared between the apps it serves as that budget is. Three
answers of a witness are kept apart:

| The witness | This write | The level |
|---|---|---|
| answers "held" within 1 s | acknowledged, if the backlog is within its bounds | goes on |
| answers "no room" | waits for the bucket | goes on; the next write asks again |
| does not answer within 1 s, or answers with an error | waits for the bucket | ends for this tenure (section 3.2) |

One second is the mark the validity probe uses for a slow bucket write:
a witness slower than that is no faster than what it stands in for.
After a missing answer the witness may or may not hold the segment. The
owner uploads it as any other, and a takeover that finds it on the
witness uploads it: a write that was never acknowledged may then be
kept, as a late upload may be today.

A witness that could not put a segment on its disk (a full disk, a
failed fsync) answers with an error and accepts nothing more until it
is restarted. It never answers "held" for bytes whose fsync failed.

Three numbers are exported: the backlog in bytes and the age of its
oldest segment, per node as the highest among its actors, and the bytes
a node holds for others. A write that waited at a bound is counted.

### Which classes use the level

**A class is `strict`, `batched` or `peer-held`.** The first build adds
the third value of `writes` and changes nothing in the other two.

A `peer-held` class is a strict class whose waits on the bucket for a
write become waits on the witness. Its writes are captured and cut into
segments exactly as a strict class's are:

| In a `peer-held` class | Returns, or lets the event go on, once |
|---|---|
| `exec-durable` | the witness holds the write (this level) |
| the upload of plain writes at an event's end | the witness holds them, wherever a strict class waits for the bucket |
| `storage.flush` | the bucket holds every write committed before the call: its meaning does not change, and the backlog is empty when it returns |
| `storage.delete-self-durable` | the bucket holds the delete, as today |
| a reset, a snapshot after one, an idle one | taken only when the backlog is empty, on the bucket's head |
| a periodic snapshot | copied at an event's end, sent once the bucket has the segment there (amendment of 2026-12-24) |

`storage.flush` **captures and drains**: it first captures this event's
committed writes that have not yet been queued, then waits for those
segments and all earlier queued segments to reach the bucket. Waiting
only for the existing queue to empty is insufficient.

`storage.flush` is how an app asks for the bucket by name for one write
in such a class (section 3.5). It takes no new option, so the guest
interface does not change; the comment on `exec-durable`, which says
"replicated to the bucket", gains the sentence for this mode. A tenure
with no witness, or whose level has ended, is strict throughout.

**A batched class does not use the level.** Its `storage.flush` and
`exec-durable` keep the strict acknowledgement. Three reasons:

- A batched actor has one segment in flight and two positions, the
  captured one and the acknowledged one (ADR 0034, sections 2 and 5).
  This level puts several acknowledged segments ahead of the bucket.
  Joining the two means a second set of positions on the witness and a
  new answer to what a batched actor may lose, and that is a design of
  its own.
- What was measured is one segment per durable call. A batched flush
  waits for the segment in flight and then for its own; moving only the
  second wait to a witness was not measured.
- A batched class already chose what it may lose for speed. A second,
  different weakening in the same class is the combination an app is
  least likely to reason about correctly.

The cost is stated: in the run of 2026-11-28 the room and its pusher
are batched classes, so the first build does not shorten the delivery
tail that the second condition of section 1 measured. A class moved
from `batched` to `peer-held` trades the batched class's unanswered
uploads for one witness round trip per event, which is a different
workload and is measured before it is recommended. The question is
reopened with that measurement, not before.

**Also not in the first build**, as section 3 allowed either way:

- the takeover with a silent witness waits; "proceed after a deadline"
  (section 3.4) is not built. An operator accepts the loss by a command
  that names the actor;
- no per-call option to ask for the strict level beyond `storage.flush`.

## Amendment (2026-12-01): a takeover that is itself interrupted

Amends section 3.3 and the record of section 3.2 for the 0.12 build.

**The gap.** Section 3.3 has the new owner acquire at generation G+1,
then seal, upload and restore. Its acquisition replaces the record that
named the witness of G. If the new owner stops between that write and
the upload of the sealed tail, the record at G+1 no longer says that a
witness holds acknowledged writes of G. The next node takes over from
the bucket and they are lost, with one node lost at a time.

**The rule.** Ownership record **version 3** carries version 2's
recorded head and two additional fields, not one:

- `witness`: the witness of this tenure, with the id of its store, or
  none;
- `tail`: a witness that may still hold acknowledged writes of an
  earlier generation, with the id of its store and that generation, or
  none.

Then:

1. An acquisition over a record that is held and names a witness
   writes that witness and the record's generation as its own `tail`.
   An acquisition over a record that carries a `tail`, held or
   released, copies it unchanged. A record never drops a `tail` by
   being acquired.
2. A hold whose record carries a `tail` **resolves it before it
   restores**: it asks that store to seal the generation, uploads what
   the store holds above the bucket's head, in order, and tells the
   store it landed. Only then does it restore and serve. Each step can
   be repeated: a seal is asked twice without harm, and the uploads are
   the same bytes under the same keys.
3. A hold that ends after resolving releases a record with no `tail`.
   One that ends before, for any reason, releases a record that keeps
   it.
4. A hold that carries a `tail` names no witness of its own: that
   tenure is strict. The record therefore holds one witness or one
   tail, never a list. Every other acquisition, whose new record
   carries no `tail` (an actor's first record included), picks its
   witness as section 3.2 says.
5. The owner of a tenure with a witness releases a record with neither
   field only once its backlog is empty. A release written with a
   backlog still on the witness, by a node whose replication failed or
   whose lease ran out, turns its `witness` into a `tail` at its own
   generation. The same node acquiring its own actor again follows rule
   1 like any other.
6. A `tail` is also resolved, without asking its store, when the
   chain the restore selects holds a validated segment of a generation
   above the tail's: that generation uploaded only after resolving it
   (the argument of ADR 0035, section 3). So a store lost for good
   after its tail was carried over does not block a later takeover of
   an actor that has written since.
7. A record that must carry a `witness` or a `tail` is written in the
   new version or not at all. If a live node cannot read that version,
   the acquisition is refused; it never falls back to an older version
   that would drop the field.

**The store id.** A witness's files live in one directory with an id
drawn when the directory is created. The record names the id beside the
node. A seal is answered only by the store with that id. A node that
came back under the same name with an empty disk has another id, and
its answer counts as no answer: the takeover waits, as for a silent
witness. Under a matching id, "nothing held above the bucket's head" is
true: everything that store ever answered for is either still there or
was dropped because the bucket has it.

**The cost.** After a takeover from a node that stopped uncleanly, the
actor is strict until it is next released cleanly. Naming a new witness
in the same tenure needs a second write of the record by its holder,
which no hold made in `0.12`; a hold makes it since `0.13` (amendment of
2026-12-07).

**Accepting a loss** is one write per actor. The operator's command
takes a record that names nobody, or whose holder is free by the
evidence an acquisition needs, and that carries a `witness` or a
`tail`. It writes it one generation up, naming nobody, with neither
field and its recorded head (ADR 0035) as "unknown", and logs the
actor, the store and the generation given up. It is given an actor, or
a node: then it does this for every record that names that node's
store. A record names its witness even when the backlog is empty, so
after two nodes are lost together every actor of that pair waits, not
only those that had writes in the window; the command by node is what
ends that wait.

## Version 3 of the ownership record, as built

The record of the second amendment is `wasmkeep-owner 3`: version 2's
lines, then a `witness` line and a `tail` line, each `-` for none. A
store id is 32 lowercase hex digits; a tail ends with its generation.
A held record whose tail was left by an interrupted takeover at
generation 42:

```text
wasmkeep-owner 3
b 6f2a
43
head 41 187 09abcdef01234567
set-at 42
lower-bound
idle-since -
witness -
tail w 0123456789abcdef0123456789abcdef 42
```

- It is written only for a record that carries a witness or a tail.
  Every other record is written as version 1 or 2, byte for byte as
  before. A version 3 record with neither field does not decode.
- It is strict as version 2 is: the stored bytes must be exactly their
  re-encoding. It never holds both fields (rule 4). A witness is only on
  a held record, and never on the holder's own node. A tail's generation
  is below a held record's and at most a released record's (rule 5).
- Rules 1, 3, 5 and 7 live in the code that writes every record, so no
  caller writes one that drops a pointer. An acquisition copies a tail,
  or turns a held record's witness into one. A release keeps it unless
  the hold resolved its tail or drained its backlog. A record that must
  carry a field is written in version 3, or the acquisition is refused
  and the release stays pending. It never falls back to version 2.
- Version 3 is written only while its gate is open: the app's floor at
  `0.12` or above, and every live node announcing `witness` and
  `recorded-head`. A node of `0.11` reads a version 3 record as
  corrupt, so the gate keeps one away from it. A read of the gate that
  found it open stands for 10 s; past that, a record that must carry a
  field is not written until the gate is read again (an acquisition is
  refused and read again once, a release reads it again first), so an
  "open" never goes stale without bound.
- Readers that judge a released record against the bucket do not take
  a record with a pointer as proof that the bucket holds every
  acknowledged write:
  - an idle expiry and the idle sweep leave the actor alone;
  - `verify` does not judge its recorded head against the history;
  - an export with `--require-owner-match` refuses it.
- A whole-app restore removes the ownership records with the state it
  replaces, and writes none: each actor's first one after it is new (ADR
  0033). It discards the pointers on purpose and says so for each actor.

## The owner's side, as built

A tenure whose hold names a witness (and carries no tail) acknowledges
on it. The witness is named in the record at acquisition (below, "The
takeover, as built"; since `0.16`, on a node that tends its tenures, by
the holder right after its restore: amendment of 2026-12-14); only a class the version marks `peer-held` asks
for it ("The gate opened, as built").

- Each segment is queued for the bucket and appended to the witness, in
  order. The hold's uploader sends the queue's oldest segment, one at a
  time, under the bounds of a strict upload. When a segment the witness
  held lands, the witness is told in the background, never at a write's
  expense (once the level ended too, so that it drops what it held).
- A segment larger than the backlog's 4 MiB bound is never sent to the
  witness: it waits for the bucket, as after "no room". A segment that
  reached the bucket without the witness holding it ("no room", too
  large, a reset or a first snapshot) leaves the witness's head behind
  the next append's parent, so the witness is told of that landing
  before the next append; if it cannot be told, the level ends. Once the
  level ended no append follows, and a landing still owed is told in the
  background like the others: the witness may hold that segment all the
  same (its answer came late, or never). When the hold ends, the tenure's
  last landing is told once more, for the ones that were lost
  (amendment of 2026-12-06).
- A write is acknowledged when the witness answered "held" within a
  second, the backlog counting its segment is within 4 MiB and 2 s, and
  the hold is still valid. Validity is read under the hold cell's lock
  after the answer, never before the request. Otherwise the write waits
  until the backlog is back within the bounds or its own segment has
  landed (then it is acknowledged there, as a strict write is). A
  landing that finds the hold no longer valid acknowledges nothing.
- The hold's acknowledged head, and so the recorded head its release
  freezes (ADR 0035), moves at the acknowledgement: at the witness's
  answer for a write the witness holds.
- A hold acquired naming a witness starts drained (nothing is on it
  yet), and is marked drained again whenever its backlog is empty. An
  acknowledgement on the witness clears the mark; one by the bucket
  alone does not. A release names neither field only from a drained hold
  (rule 5), so a hold whose restore fails, or whose class acknowledges
  at the bucket only, releases neither.
- The rules live in `wasmkeep_cluster::backlog`, which the node and the
  simulation both drive.

**The store** holds what it was asked to under `<data_dir>/witness/`: its
id at the root, and each tenure in a directory of its own under
`tenures/`, so no actor's name meets the store's own files whatever its
tenant is called. A name's component is at most 200 bytes (the owner
names a longer actor by a digest). It holds at most 8 MiB and 8192
segments of one tenure, and answers "no room" past either, so a seal's
answer is bounded (about 13 MiB with its framing) and every node reads
it; a call's body is bounded by one append of 4 MiB. A failed sync or
installation poisons the store until it is reopened; a file it cannot
stage fails that call only. A full replay record answers "no room",
which keeps the level. A draining node refuses new appends, which ends
the level for the tenures that ask (amendment of 2026-12-06), and reports
drained once the store holds nothing more of the app, or after 30 s with
bytes left, which it logs with their tenures.

A process that stops cleanly also takes no new appends, and keeps its
cluster port up for at most 10 s while owners land what the store holds.
It waits only for **live** tenures: those holding bytes that had an
append, a `landed` or a seal within the last 3 s (the backlog's 2 s age
bound plus the second an owner takes to tell a landing). Bytes no owner
is landing here (a `landed` lost, an owner killed or cut off, a tenure
held before this process) are not waited for; the stop logs them and
leaves them where they are. The stop of an app's runtime waits the same
way for that app's live tenures. Neither ever removes a file or changes
the store's id: what a record's `witness` or `tail` names is still there
for the seal of a later takeover, whatever the wait decided. A tenure
that is over and holds nothing is removed (amendment of 2026-12-06).
Bytes of a tenure whose owner stopped uncleanly stay until a landing is
told: a takeover tells a store of a landing only after uploading what its
seal returned (best effort), and does not ask the store at all when a
later generation covers the tail (rule 6), so such bytes can stay on disk
until the store's sweep finds that the actor's record shows the tenure
over, or finds them in the bucket (amendments of 2026-12-12 and
2026-12-23).

What each end of such a hold does:

| End of the hold | What it does |
|---|---|
| Clean stop, drain's hand-over, move, hibernation | flushes the backlog first (the `Flushed` barrier of ADR 0034, section 6), then releases with neither field |
| Park (sockets open) | flushes first; a hold that cannot is given up and released instead of parked |
| Past the flush's deadline | a clean stop gives the hold up; a hand-over or a move is busy and tried again; a hibernation keeps the actor resident |
| A failed upload, a failed flush, a lapsed lease, a panic with a backlog | the hold is given up; its release, written once the node may write it (ADR 0020), keeps the witness as a tail at its generation, and the head it froze |
| The same process acquiring again | rule 1: its own witness becomes the tail, resolved like any other |

`storage.flush`, a reset, the snapshot after it, an idle one and
`delete-self-durable` wait for an empty backlog first, so they keep their
meaning. A periodic snapshot does not (amendment of 2026-12-24). A hold keeps its
level until it ends: a deploy that changes its class's mode of writes
takes effect at the next hold.

## The takeover, as built

**Who the witness is** (since `0.16`, the store chosen this way is
written by the holder after its restore, not at acquisition, once the
upgrade to `0.13` is finalized: amendment of 2026-12-14). An acquisition whose new record carries no
tail, for a class that uses the level, names a witness when the gate of
`wasmkeep-owner 3` is open: the app writes the recorded-head format, its
upgrade floor is at `0.12` or above, every live node of it announces
`witness` and `recorded-head`, and so does this node. The witness is the
highest rendezvous weight for the actor's address, the owner left out,
among the peers the owner may send to that serve the app, announce
`witness`, publish a store id in their heartbeat and a cluster listener,
and are not draining or suspected: the second weight when the owner is
the first. No such peer, or a closed gate, gives a strict tenure. A read of
the gate that gets no answer (the floor or the node listing not read
within a lease attempt) leaves what was last read, and a gate last read
open more than 10 s ago, or never read since the process started, reads
closed: on a slow bucket, the first acquisitions after a start can be
strict tenures, with no fault anywhere. So can one made while the peer
that would be the witness is suspected (it failed to take an event, for
a heartbeat horizon) or missing from the peer list. The level is chosen
at acquisition and kept for the tenure: a witness that becomes available
later is named by the actor's next tenure, never by this one (section
3.2; since `0.13` by this one, amendment of 2026-12-07), and a strict tenure is never weaker than the bucket. An idle
expiry names none. A record that names a witness the tenure does not
start on (its level refused) is strict, and its hold is marked drained at
every acknowledgement, since nothing of it is on the witness.

The gate is read only for a class that uses the level, at most every
10 s, and again when an acquisition is refused because the record
carries a pointer and the gate looked closed (or was read more than 10 s
ago); a strict class reads nothing more than before. A release that must
keep a pointer reads it again first, with the gate looking closed or read
more than 10 s ago.

**The actor's name on a witness** is relative to the signed app, which
the witness puts in front of it: the actor's class and its name as its
keys encode it, or, for a name whose encoding a witness does not take, an
`H` and a digest of the name.

**Resolving a tail** (rule 2), before the restore and before `verify`:

1. List the actor's history; the head of the chain a restore would
   select. A head of a later generation than the tail's covers it (rule
   6): resolved, the store not asked.
2. Ask the named store to seal the tail's generation at that head, on
   its node's cluster port, or locally when this node is the store. An
   answer from another store id, an error, a refusal or no answer within
   5 s is no answer. A store that says the head is behind what it knows
   landed is asked again after a new listing, three times at most.
3. Check that what it returns is one chain on that head, of the tail's
   generation; upload it in order, create-only, while the hold is valid
   (the same bytes under the same key are this upload's, so an old
   owner's late upload of a segment is harmless). A head of an earlier
   generation than the tail's, while nothing of that tenure is known to
   have landed, need not be the tenure's base: an earlier owner's late
   segment can land on the position the tenure restored from after it,
   and the chain a restore selects then ends there. The store returns
   the whole tenure, its first segment naming the base, and it is
   uploaded only if a restore of the same listing with it added ends at
   its last segment; a listing without the base is listed again. Once a
   segment of the tenure is known landed, such a head is a listing behind
   the bucket.
4. Tell the store they landed (best effort: the bucket holds them; a
   store not told keeps their files).
5. Restore from a new listing that must reach the last segment
   uploaded, or the covering head; a listing behind it is listed again,
   never restored. Only once the restore is verified is the hold marked
   resolved, under its cell's lock: a hold that resolved and could not
   restore releases keeping its tail, and the next taker resolves again
   (the store answers that a head behind what it was told landed is
   behind, until the listing shows it).

A tail that cannot be resolved (the store silent or another store, the
bucket failing, a chain broken) releases the hold keeping the tail. The
actor's acquisitions on that node then back off as the recorded-head
visibility wait does (1, 2, 4, 8, 16, then 30 s), the request gets a 503,
and the node logs the actor, the store's node and id and the generation,
and counts the wait by reason. The node that is the store answers a
takeover locally, so the witness taking the actor over seals its own
store.

**A parked hold** that ended with an empty backlog, woken by the same
process while its record still names that process at exactly its
generation, gives no tail: nothing was acknowledged on its witness that
the bucket lacks, so the wake names a witness again instead of turning a
drained witness into a tail. Any other record follows rule 1.

**Accepting a loss** is `wasmkeep actor accept-loss`, by actor or by
node (every record of the app whose witness or tail names that node,
whatever its store id now). It takes a record that names nobody, or
whose holder is free by the evidence an acquisition needs (judged on the
operator's clock and, for an ended lease, on the bucket's time for its
last write too), writes it one generation up, conditionally on the
version read, naming nobody, with neither field and its recorded head
unknown, so that no hold waits for a head the bucket never reaches. It
prints each actor, the store and the generation given up.

**Other writers and readers.** `wasmkeep cluster forget` and the removal
of released node leases keep the lease of a node a record names as its
witness or tail. `actor export` labels a version 3 record with its
pointer. A whole-app restore discards pointers and says so (above).

**Not built: a live restore that discards a tail.** The live restore of
one actor (`wasmkeep actor restore`) runs on the actor's owner, after its
takeover resolved any tail, so in the ordinary case nothing is discarded.
While a takeover waits for its witness, the restore waits too: its
request stays pending and is retried, and the command reports no outcome
within its `--wait` (the request expires after 50 minutes). The way out
is to accept the loss first, then restore. A restore that replaced the
state over an unresolved tail would have to keep every other upload of
that tenure from landing first: any segment of a later generation in the
bucket resolves the tail for every later takeover (rule 6), so a tenure
that uploaded one write and stopped before its reset would have given up
the tail without saying so. It is left for a later change.

**Metrics:** the largest backlog of one actor in bytes and the age of
its oldest segment, writes that waited at the backlog's bounds,
takeovers that waited by reason, tails resolved by how, and segments
uploaded from a store.

**Observability, as built.** What shows the level at work on live nodes
([monitoring](../monitoring.md)):

- `wasmkeep_witness_tenures{class, level, reason}`: the resident tenures
  of each `peer-held` class at the level (`peer`) or strict, with why
  (`unnamed`, `tail`, `refused`, `ended`). It is read at scrape time from
  each tenure's backlog, so a write's path is unchanged; strict classes
  are not counted. Its strict share some minutes after a rolling restart
  says how many tenures came back at the level.
- A takeover that sealed a tail logs one line before its first upload
  (the actor, the tail's generation, the store's node and id, the head and
  the segments sealed) and counts `wasmkeep_witness_tails_started_total`.
  The rule's code calls the node once, after the chain is checked, so a
  store asked again after a listing behind the bucket is not counted
  twice. A start without a resolution after it is a takeover cut between
  its seal and its uploads.
- `wasmkeep_witness_calls_total{call, answer}` on the store's side, its
  answers bounded to `held`, `ok`, `no_room`, `behind`, `failed` and
  `refused`, counted on plain atomics.
- `wasmkeep_witness_call_seconds{call}` (each answered call's round trip,
  on the sender) and `wasmkeep_witness_fsync_seconds` (the store's fsyncs
  of one call), on buckets fine enough around 32 ms to read against the
  estimate of section 1, and a `witness` span for each call made inside a
  sampled trace: the call, the store's node and the answer, never a
  segment's bytes.

## The gate opened, as built

**The opt-in** is the class's mode of writes, as section 3.5 and the first
amendment say: `writes = "peer-held"` in the project file, `deploy
--writes CLASS=peer-held`, or `serve --writes CLASS=peer-held` for a class
given with `--actor`. A version with such a class is `wasmkeep-manifest
9`: manifest 8's lines and `writes <class> peer-held`, written only for a
version that has one, so every other version keeps its format, bytes and
id. A class has one mode: a manifest that names a class both `batched`
and `peer-held`, or a format 9 without a `peer-held` line, does not
decode. Its row is `Gate(["witness", "apart", "assets", "rate_limits",
"flush", "ends", "front"])`, since `0.12`.

A deploy, a rollback or a whole-app restore that writes such a version is
refused, in this order, each refusal naming what to do:

1. a live node of the app that does not announce `witness`: a node of
   `0.11` (upgrade it or stop it), or one of `0.12` without a cluster
   listener or with the word withheld (start it with a listener and
   without `--no-witness`, or stop it). The nodes come first because,
   beside a node of `0.11`, the floor is always below `0.12` and would
   hide the node that blocks;
2. the app's floor below `0.12`: `wasmkeep cluster upgrade finalize`;
3. the app writing ownership records of version 1, since a record that
   names a witness is version 3 and needs the recorded head: `wasmkeep app
   format --enable`;
4. the rest of the row's gate.

The rule is `wasmkeep_cluster::upgrade::peer_held`, which the deploy path
and the two-versions simulation both call.

**The level** is used only by a class the version marks `peer-held`; a
strict class is strict, as before the build. A deploy that changes a
class's mode takes effect at the actor's next tenure: a hold keeps the
level it acquired with, and a hold moving between strict and `peer-held`
switches its mode without a flush (batched to either flushes first, as
batched to strict always has).

**The word.** Every node of `0.12` with a cluster listener announces
`witness`, opens its store under `<data_dir>/witness/` and answers the
witness calls. A node without a listener never does: the calls arrive on
the cluster port only, so it could not answer a seal. `serve
--no-witness`, or `[process] witness = false` in a node file, withholds
the word for a test or for an operator who wants the bucket's
acknowledgement back: while that node is live, the app's gate of
`wasmkeep-owner 3` is closed, so no new tenure names a witness (a tenure
already acknowledging on another node's witness keeps its level until it
ends), and a deploy of a `peer-held` class is refused naming it. A node
that withholds the word does not open its store, so a takeover that needs
its seal waits until the word is back, and records keep naming a witness
until their actor's next clean release: to roll back, deploy the class
back to strict, let its actors be released cleanly, drain the node, then
withhold the word.

**What a `0.11` node sees.** Nothing new. Before the finalize no tenure
names a witness (the gate needs the floor at `0.12`), and no deploy of
manifest 9 is accepted while one is live; after it, the floor stops a
`0.11` binary before it serves: on the floor, or on manifest 9, which
it cannot read, once that is current.

**Tested.** `madsim_two_versions` deploys the class in its schedule,
refused or accepted through the real rule, and sometimes back to strict,
with a node that may still run the version before; a deploy that skips
the rule is a mutation it catches. A cluster test over TLS deploys a
`peer-held` class on an app finalized at `0.11`: refused naming the floor,
accepted after the finalize, followed by the three nodes, and the owner
killed under writes loses none. `scripts/mixed-version.sh` checks the
refusals beside a `0.11` node and before the finalize, the deploy after
it, and the returning `0.11` node, which stops on the floor after the
finalize and on manifest 9 once it is current (it reads the current
manifest first), serving nothing either way.

## Amendment (2026-12-06): when a store forgets a tenure

The first build never removed anything but landed segments. A store kept
a directory, its base and up to two more files for every tenure that
ever named it, read and synced them all at every start, and kept for
good the bytes of a tenure whose last landing it was not told. This
amendment says when a tenure is over as far as its store can know, and
what the owner and a draining witness do so that a store ends up empty.

**When a tenure is over.** A store knows one thing about the records in
the bucket: a call for a tenure of generation N comes from a hold whose
record named this store at N (an append, from the owner; a seal, from a
takeover whose record carries that tenure as its tail). A record names a
witness only when it carries no tail (rule 4), and a tail is dropped
only by resolving it (rules 2, 3 and 6) or by accepting its loss. So
once a tenure of generation N of an actor is on a store, every earlier
tenure of that actor on it is over: it ended with an empty backlog, or
its tail was resolved, or its loss was accepted, before N was acquired.
From then on, for a generation below the actor's newest on the store:

- an append is refused, with the tenure's files there or not (a late
  append of a superseded owner can no longer bring a tenure back);
- a tenure that holds nothing is **retired**: its landing mark, its seal
  and its base are removed, the base last, so that a removal cut short
  leaves a tenure the store opens and retires again; then its directory,
  and the directories above it that this leaves empty;
- a seal of a tenure that holds nothing is answered "behind", never
  "nothing held above this head", with its files there or not: what it
  landed is no longer read from them (a removal cut short may have taken
  the landing mark and left the base). No hold that may still restore
  asks it (its record would carry that tail, and the later tenure could
  not have named a witness);
- a landing told to a tenure that holds nothing stores nothing.

So nothing is written to a tenure that waits to be retired, and a
removal that fails does not stop the store: that tenure's files stay
until the node's next start, and the node logs it once.

**Generations that start over.** The rule compares generations, and an
app deleted and created again (`deploy --recreate`) starts them over,
while the store on each node's disk outlives the app. Left there, an old
tenure of a higher generation would refuse every append of the new app's
actor of the same name and answer its seals "behind". So a store never
keeps tenures across that:

- A node that reads the app's tombstone, and stops serving it, removes
  what its store holds of the app: a deleted app's writes are gone with
  it, and they no longer count against what the store may hold.
- Each store keeps, beside itself (`<data_dir>/witness-apps/`), the epoch
  it last served each app at: a digest of the app's `recreated` marker
  alone. At a start under another epoch it removes what it held of the
  earlier app, bytes included, before it answers a call (a node that was
  down through the delete).
- A store with no epoch on record (written by 0.12.0) keeps its tenures,
  unless the node's local copy of the marker is there and differs from
  the bucket's: that node has not served the app since it was created
  again. The finding is kept in the app's local folder until the store
  has acted on it and recorded the epoch, so a start that fails in
  between does not use it up.

What this deliberately does not do:

- *The epoch is not the one the app's files carry* (ADR 0030), which a
  restore changes too. A restore writes its marker when it is prepared
  and can be called off, with acknowledged writes still held on a
  witness; and generations do not go down across a restore (ADR 0045).
- *Nothing is removed when a node stops serving an app for any reason
  but a tombstone it read.* A restore's fence stops the node the same
  way, and removes its local files.
- *A local marker that is missing proves nothing*, for that reason: the
  node may have served the app up to a restore that was called off.
- *The epoch is not part of the tenures' names.* A changed name would
  hide what a store holds from the seal of a takeover across an upgrade.

**What is left for an operator.** An app deleted and created again
while a node ran 0.12.0, when that node was down through the delete (it
read no tombstone) and has no local marker that differs: its store
keeps the earlier app's tenures at its first start on this version.
Actors of the new app that it witnesses under the same names are strict
until their generation passes the old one, and a takeover that asks it
to seal waits (503) until `wasmkeep actor accept-loss`. The release
note says so.

**What is kept, and why.**

- *An actor's newest tenure on the store*, sealed or not, holding
  something or not. Sealed and empty is not enough to retire it: a
  takeover that sealed it, uploaded its tail and told the landing can
  stop before its restore is verified, and the next one, with a listing
  behind the bucket, must be answered "behind" (the tenure's landing
  mark says so), not "nothing above your head". It is also what refuses
  a late append of its generation. So a store keeps one small directory
  per actor it witnessed, not one per acquisition.
- *What a tenure still holds.* A retirement never removes a segment. The
  argument above says the bucket holds what an earlier tenure
  acknowledged (or that it was given up), so those bytes could go when a
  later tenure passes them; removing bytes on an inference about records
  the store never read is left out of this change. The sweep of the
  amendment of 2026-12-12 drops them on what the bucket itself returns,
  never on that inference.

Retirement runs after the call that made a tenure retirable has its
answer, off its path, one tenure at a time; a start retires what an
earlier version left. Two mutants of the store are caught by the
simulation (`madsim_witness_retire`): one that retires an actor's newest
tenure (a restore behind acknowledged writes), one that lets a tenure
that is over take an append (the tenure comes back for good), and one
that keeps the tenures of an app created again (its newest tenure is
refused).

**Landings a store was owed.** Two cases left bytes that nothing dropped:

- A segment the witness held whose answer came after a second, or never:
  the level ends, the owner's uploader lands the segment, and it counted
  as "not held" (owed before the next append), but no append follows the
  end of the level. Such a landing is now told in the background, like
  the landing of a held segment: at the landing if the level has ended,
  or when the answer that ends it comes.
- A `landed` that was lost (it is best effort, in the background). When
  the hold ends, for any reason, the owner tells the tenure's last
  landing once more.

Neither is waited for by any write. After the level ended the owner
stops once it has told a landing at or past the last segment it asked
the witness to hold: the store holds nothing later, and every later
write of the tenure would otherwise cost it a call. A store told nothing
still keeps the bytes (an owner killed, a witness unreachable at both
moments): they count against its 256 MiB until a takeover seals and
lands them.

Both are sent only to a witness whose node announces a new capability
word, `witness-landings`. The store of 0.12.0 could record a landing at
its tenure's base and then refuse to open (fixed in 0.13.0, whose store
answers such a landing without storing it), and these landings reach
that case more often than the ones 0.12.0's owner sent. Beside a witness
without the word, an owner tells exactly what 0.12.0 told.

**A draining witness** refuses a new append instead of answering "no
room". "No room" keeps the level, so every later write of the tenure
asked again, and would be held again if the drain were cancelled or
merely slow. The refusal ends the level for that tenure: its writes wait
for the bucket and leave nothing more on a node that is leaving. A
process that only stops still answers "no room" (it is back under the
same store id within the tenure's life more often than not). A replay
of a held append, landings and seals are answered as before.

**`drained` and the records that name the node.** A record names its
witness for the whole tenure, whether or not anything is on the store,
and a takeover after an unclean stop asks that store to seal (rule 1).
A node that reported `drained` could therefore still be needed, and
removing it left those actors waiting until `accept-loss`. Making a
record stop naming its witness needs a second write of the record by
its holder, which a hold makes since `0.13` (amendment of 2026-12-07:
a record stops naming a node that drains without waiting for its
actor's release); and holding back `drained` until every such tenure ends would
stall a rolling upgrade behind actors that never hibernate, though a
node that restarts with its data directory is the same store. So
`drained` keeps its meaning, and the node says what it does not mean:
once it has nothing else left, it counts the app's ownership records
whose witness or tail names it (one listing and one read per record),
before it first reports `drained` (it waits 30 s at most for that
count), and again every minute, logging the count when it changes. An
app whose current version has no `peer-held` class counts nothing and
pays no read; one that has such a class counts whether or not this
node's store was ever asked to hold anything, since a record names its
witness before its actor's first write.
Removing a node waits for a count of zero; `wasmkeep cluster forget`
already refuses a node a record names.

**The store's syncs.** An installation or a removal synced every
directory from the file's up to the data directory, about eight for a
segment, under the store's one lock. It now syncs the directory it
changed, and the parent of each directory created since the last sync
(a new tenure's, once). A start syncs each directory it reads once,
which settles what a process that died between a rename and its sync
left. The replay of an append is found by its key, not by comparing
every held segment, and what only reads the store's counts (the drain's
pass, the gauges, a runtime's start and stop) no longer takes the lock
that a call holds across its syncs.

## Amendment (2026-12-07): a holder that names a witness again

Until now a tenure chose its level when it acquired and kept it. A witness
that restarted, a takeover after an unclean stop, or an acquisition made
while the gate could not be read left the tenure strict until its actor
was next released cleanly: after a rolling restart, every tenure whose witness
had restarted. This amendment lets a tenure get the level back without
being released. Built in `0.13.1`; "As built" below says where the build
differs from the rules as first written.

Two things can bring the level back. A **resume** uses the store the
record already names and writes nothing to the bucket. A **rewrite** is a
second write of the ownership record by its holder, at the same
generation, naming another store or none.

### What every acquisition already guarantees

Every write that takes an ownership record (an acquisition, an idle
expiry, an accepted loss) is conditional on the version returned by the
read it decided on. On an S3 bucket that version is an entity tag, which
can be a function of the object's bytes alone: the condition is "these
bytes", not "no write since". That has been enough because a record's
bytes never return to an earlier value: an acquisition raises the
generation, and a release keeps it and names nobody.

A rewrite keeps the generation, so it is the first write that could bring
bytes back: a holder that named store A, then B, then A again would write
the first record twice, and a delayed copy of its own first rewrite could
then land on it and point the record at B while writes are acknowledged
on A. The rules below keep the invariant instead of adding a counter to
the record. They are lettered W1 to W8, apart from rules 1 to 7 of the
amendment of 2026-12-01.

### The rules

- **W1. Only with the level off and nothing owed.** A tenure resumes or
  rewrites only while it acknowledges at the bucket and its backlog is
  empty: every segment it queued is in the bucket. So nothing
  acknowledged is held only by a store the record is about to stop
  naming.
- **W2. The rewrite is a conditional write on the hold's own version**, as its
  release is. A takeover that read the record before the rewrite fails
  its condition once the rewrite has landed, and reads again; a rewrite
  sent after a takeover landed fails its own, and the hold ends.
- **W3. The rewrite keeps the generation.** The tenure's chain of segments
  goes on, a store's seal is still of one actor at one generation, and a
  takeover's tail is one store: the last one the record named.
- **W4. A tenure never writes a record it wrote before.** It names each store
  id at most once and writes "no witness" at most once, the record it
  acquired with included. A tenure with no value left to write stays as
  it is.
- **W5. The order.** The holder tells the new store where the bucket's head is
  (a `landed` call) and gets its answer under the store id it is about to
  name; then it writes the record; only once that write is known to have
  landed is a write acknowledged on the new store. Naming no witness is
  the same write without the first step.
- **W6. A rewrite whose answer is lost is sent again**, the same bytes on the
  same condition, until it is confirmed or the record is another
  holder's. Until then the tenure acknowledges at the bucket only, and
  does not resume. Its release, if it comes first, takes the version of
  the rewrite when it finds exactly those bytes, and writes neither
  field: nothing was acknowledged on a witness since the backlog was
  empty.
- **W7. The rewritten record carries the tenure's acknowledged head** as its
  recorded head (ADR 0035), set at the tenure's generation, as a lower
  bound. Until now a held record kept what its hold inherited, and a
  takeover learned the rest from the witness: a store refuses a head
  behind what it was told landed. A rewrite moves the record to a store
  that knows nothing of the tenure, so the record itself must say how far
  the tenure got. A takeover inherits that head and does not restore
  below it. The tenure goes on after it, and may collect the object at that
  head: ADR 0035's amendment of 2026-12-24 says how it is proven then.
- **W8. A store learns of a tenure only by an append**, and an append is sent
  only after a record that carries no tail named that store. The call of
  W5 creates nothing on a store that does not know the tenure. This
  keeps the argument of the amendment of 2026-12-06: a tenure on a store
  means every earlier tenure of that actor there is over.

### When

A tenure **resumes** when the store its record names answers again under
the same id. It asks after 1, 2, 4, 8, 16, then every 30 s while that node
is in the view, announces `witness` and is not draining. A level that ends
again within a minute doubles the wait, up to 5 minutes.

A tenure **rewrites** its record when:

| What happened | The record then names |
|---|---|
| It acquired with a tail, resolved it, and its restore is verified | the witness chosen for it, or none |
| It acquired with no witness, and one can be chosen now | that witness |
| Its witness's node answers as another store (an empty or replaced data directory) | the witness chosen for it, or none |
| Its witness's node is asked to drain, says `drained` or `stuck`, has no drain line, or withholds the word; or its level ended and the node has been out of the view (or said `draining` unasked) for 2 minutes since | the witness chosen for it, or none |
| Its witness has not answered for 2 minutes and another node can be chosen | that node's store |

The witness is chosen as at an acquisition (section 3.2), the store being
left behind left out. A witness that is only silent, with no other node to
choose, keeps its place in the record: it most often comes back, and the
tenure resumes on it.

At most one rewrite per tenure in 5 minutes, and the first no earlier than
10 s into the tenure. A witness that flaps therefore leaves the
tenure strict, which is never weaker than the bucket.

### What a store keeps of a tenure it was dropped from

What it keeps of any tenure: its directory, its base, its landing mark and
its seal. It is told the tenure's last landing when the record stops
naming it, so it holds no segment the bucket lacks. No takeover asks it
again, so nothing rests on it: its bytes are in the bucket (W1) and
its landing mark is in the record (W7). Nothing removes the
tenure for having been dropped: it is the actor's newest tenure on that
store until a later generation of the actor names the store, and is
retired then (amendment of 2026-12-06).

No counter of namings is kept. Across tenures the generation is that
counter. Within one tenure a store is named at most once (W4), and a
resume is not a naming: the record never stopped naming that store, so
every takeover in between would have sealed it. Calls of one tenure on one
store are ordered by their position, which the store already checks: its
landing mark only rises, an append at or below it is refused, and an
append must follow the head.

### The gate

Both are used only while the gate of `wasmkeep-owner 3` is open and the
app's upgrade floor is at `0.13` or above. There is no new format: a
rewritten record is a `wasmkeep-owner 3` record, or a version 2 record
when it names no witness. Its recorded head uses the fields version 2
already has. Before the upgrade to `0.13` is finalized no holder rewrites
and no tenure resumes, so a node of `0.12` sees nothing new.

One answer of the store changes in `0.13.1`: a `landed` at a position of
an earlier generation, for a tenure of which the store holds no segment,
is answered as done and stores nothing. A holder that has written nothing
in its tenure yet tells a store where the bucket is that way. The store
of `0.13.0` refuses such a position, and the floor does not fence it: an
app finalized at `0.13` may run `0.13.0` beside `0.13.1`, and a node may
go back to `0.13.0`. So a node of `0.13.1` announces a capability word,
**`witness-open`**, wherever it announces `witness` and
`witness-landings` (a cluster listener, the witness not withheld): "my
store answers
`landed` at a position of an earlier generation than the tenure's". It
gates no format (ADR 0043, section 1, allows such a word in a patch
release). A holder tells a store such a position only while that store's
node announces the word in its view, read at each try and never kept:

- **A resume** whose position is of an earlier generation, on a store
  whose node does not announce it, is not asked: no call, so no silence
  is counted against the store and it is not left for being silent. The
  tenure stays strict until a write of its own generation lands, or the
  node announces the word.
- **A rewrite** leaves such stores out of the candidates it chooses from
  while its position is of an earlier generation. With none left it does
  what it does with no candidate: nothing for a tenure that names none or
  a witness that is only silent, "no witness" for a tail to drop or a
  witness that is gone or leaving.
- **An acquisition and a takeover** are unchanged: an acquisition tells
  the store nothing, and a takeover tells it only positions of the
  tail's own generation.

A holder's view can trail a node going back to `0.13.0` by a heartbeat:
one such open may still reach the store of `0.13.0` in that window, and
fails as it did before the word (it is counted as a silent answer).

### What changes for an operator

- After a rolling restart, a tenure whose witness restarted is back at the
  level some seconds after that node serves.
- After a takeover from a node that stopped uncleanly, the actor is strict
  only until the tail is resolved, not until its next clean release.
- A record stops naming a node that drains, so the count a draining node
  logs (amendment of 2026-12-06) reaches zero without waiting for each
  actor to be released.
- **The wait after two failures is shorter, not gone.** A witness whose
  data directory is lost is replaced in the record within the pace above;
  an owner lost before that rewrite landed still leaves a takeover that
  waits for `wasmkeep actor accept-loss`. So does an owner and its witness
  lost together, as before.
- A tenure that has used every value it may write (two witnesses lost in
  one tenure of a three-node cluster, without its owner restarting) stays
  strict until its actor's next tenure, and is counted.

Exported: rewrites by reason, by what they name and by outcome; resumes;
and the tenure gauge's new strict reason for a tenure with nothing left to
write.

### As built

- **The gate is beside the write.** `takeover::may_rewrite` is the rule
  (the gate of `wasmkeep-owner 3` open and the floor at `0.13`), and
  `Owners` is told the floor by whoever reads it and refuses a second
  write until it was read there. A floor is never lowered, so one such
  read stands; the gate of version 3 keeps its 10 s. A rewrite that names
  no witness needs the floor only.
- **A tenure names at most 8 stores** (W4): what it named is kept in the
  hold, at a fixed size. A tenure with nothing left to write is counted
  `spent`, and is asked again every 5 minutes: a node that joined since
  is a store it has not named.
- **A node out of the view is not a node that left.** A witness that
  restarts is missing from its peers' view for some seconds, and a
  rewrite spends a store the tenure can never name again. So a witness
  out of the view is waited for 2 minutes, as a silent one is, and the
  level resumes on it when it is back; only one that drains or withholds
  the word is left at once. "Drains" means asked to (`control/`): a
  node whose process stops also says `draining` in its heartbeats until
  its ports close, and its peers' views keep that a moment after, so a
  tenure treats it as out of the view (corrected 2026-12-13: it was
  left at once, so a restart spent a store for any tenure whose level
  ended in that window, and for any tenure whose look at its standing
  with the level on, every 30 s, fell in the stop). A node that cannot
  open the app's secrets says `draining` unasked too, but runs the whole
  drain: its store is left once it says `drained` or `stuck`, or after
  2 minutes.
- **A tenure that names no witness has a backlog**, on a node whose floor
  allows a rewrite: its level is off and its writes wait for the bucket,
  as those of a tenure whose level ended do, instead of being uploaded
  inline. That is what lets the level start when its record names a
  store. An idle expiry's hold has none.
- **The pace counts from the start of the task that tends the tenure**,
  right after its restore, not from the acquisition. While the level is
  on the task looks at its tenure when an answer ends the level, and
  every 30 s for its witness's standing; while it is off, every second.
- **One writer of a record at a time.** The rewrite is sent under the
  actor's lock, which an acquisition and the resolver take. A hold that
  ends while its rewrite is being sent is released after that lock is
  free, at most one lease attempt later; the release then finds what the
  rewrite did, by W6. The lock is for order, not for safety: a release
  that lands first makes the rewrite fail its condition.
- **A rewrite found to be another holder's** stops the tenure's uploads:
  the actor is given up at its next boundary, and its release finds the
  record superseded.
- **`witness-open` is read at each action** (`takeover::opens`): before
  a resume, from the peer view (`WitnessCalls::opens_earlier`), and over
  each candidate of a rewrite (`Cluster::rewrite_candidates`), whose
  position is the one step 3 then sends (the hold's acknowledged head).
  Step 3 reads the word again on the live view, against the position it
  sends, after the waits for the actor's lock and the backlog: a node that
  went back to `0.13.0` meanwhile is sent nothing, the attempt is
  forgotten as one whose store did not answer, and the next try chooses
  without it. The list an acquisition chooses from is not narrowed.
- **Not built:** a rewrite for a parked hold (its actor is not running;
  its record names its witness until the wake), and for a tenure whose
  record names a witness its level did not start on (`refused`).

Exported: `wasmkeep_witness_rewrites_total{why,to,outcome}`,
`wasmkeep_witness_resumes_total`, and the reason `spent` of
`wasmkeep_witness_tenures`.

### Tested

`sim/tests/madsim_witness.rs` gains the rewrite racing a takeover and a
seal, the owner stopped on each side of the record write, a taker and an
operator holding the record of before across two rewrites, a lost
answer, a release during the attempt and one beside it, a resume with an
append, an answer and a landing of before it arriving after, a tail
resolved and dropped, and one store, another, the first again. Its
record bucket has versions that are a function of the bytes and lets an
abandoned write land late; its listings can be behind the bucket, and a
taker proves the head its record carries with the real proof. Mutations
it must catch, each in the case written for it: a rewrite with a backlog
left (caught as a takeover that never serves: the record's head, W7,
keeps it from serving short), an acquisition not conditional on the
record read, an acknowledgement before the record names the store, a
tenure that names a store twice, a rewrite that keeps the head of its
acquisition, a store that creates a tenure when told of a landing, an
acknowledgement while a rewrite is unresolved, an answer of an earlier
level taken as the new one's, a release on the version its hold's own
rewrite replaced, and a release sent beside that rewrite.
`sim/tests/madsim_two_versions.rs` runs a `0.12` node, which never
writes its record twice, beside a `0.13` one that does only above the
floor, with the mutation of a node that does not ask it, and `0.13.0`
beside `0.13.1` above a floor at `0.13`, three nodes rolled down and up
one at a time under tenures that resume, rewrite and are taken over by
either build, the store of `0.13.0` modelled as refusing a position of an
earlier generation: no such position reaches a store whose node lacks
`witness-open`, and nothing acknowledged is lost at a takeover, with the
mutation of a holder that ignores the word. On three nodes
(`tests/cluster/witness_rewrite.rs`): a witness restarted under writes
is resumed with its record untouched, and a witness whose data directory
was replaced is left for a store that is there, after which the owner is
cut off with writes on the new witness only and a takeover serves them
all. The rewrite that drops a resolved tail is tested in the simulation
only.

### Alternatives

- **A counter in the record** (`wasmkeep-owner 4`): bytes never repeat by
  construction, and a tenure may return to a store. It is a new format
  with its gate, for a case (a tenure that outlives two witnesses) not yet
  observed. It replaces W4 if that case is.
- **A new generation at each change of witness.** That is a release and an
  acquisition: the actor stops and restores. It is what `0.12` does.
- **Telling a dropped store to forget the tenure.** A late copy of that
  call could reach a store named again, so it would need a counter the
  store checks, in a new call body. Leaving the tenure to the rule of
  2026-12-06 costs one small directory.
- **Waiting out a lost answer, then resuming.** It rests the promise on a
  bound on how long a request can stay in flight. Sending the same write
  again does not.

## Amendment (2026-12-12): a sweep of what no owner lands

A store drops a tenure's segments only when it is told they landed. The
owner tells it in the background, a second's try, and once more when its
hold ends (amendment of 2026-12-06); a takeover tells it after uploading
what it sealed. A store down at both of the owner's moments, or of a
version the owner does not tell again, keeps the bytes for good when the
actor's next tenures name other stores and no takeover needs them: they
count against the store's 256 MiB and the app's share, and every drain of
the node waits its 30 s and warns about them (#550, seen after a rolling
upgrade). This amendment adds a **sweep** on the store's side. Built in
`0.15`. The owner's side is unchanged: a lost landing is not retried.

### The rule

A tenure's bytes go when, and only up to where, the bucket shows them:

1. **Quiet for a day.** The node looks only at tenures that hold
   something and that no call (append, landing or seal, whatever its
   answer) has been about for 24 hours, on the process's monotonic
   clock, from the tenure's last call in this process or, for one not
   called about since, from the store's opening. A node restarted more
   often than daily sweeps nothing. Nothing is written for this clock: a
   file under the store would be a format a rollback cannot read.
2. **Judged on its last segment.** For such a tenure, under the store's
   lock, the node notes the last segment the tenure holds (its position
   and its parent's generation, so its key in the bucket) and lets the
   lock go.
3. **Read back from the bucket.** It reads that key under the actor's
   history, one GET, and compares the object's bytes with the segment's.
   The history key is found from the tenure's name: a name the store
   holds as its keys encode it (`<class>/<name>`) is the tail of the
   history key; one held as a digest (`<class>/H…`) names no key, and the
   tenure is kept.
4. **Dropped as the lost landing would have.** Under the lock again, and
   only if no call came about the tenure since step 2, the store checks
   that it still holds that segment, of the same tenure (not one
   forgotten and known again since, an app created again), with the
   bytes the bucket returned. It then drops what the tenure holds at or
   below that segment, the way a `landed` at its position does: the
   landing mark first, then the segments. Anything appended after the
   judgment stays.

What stays as it was: the tenure itself. The actor's newest tenure on
the store keeps its directory, its base, its seal if sealed and now a
landing mark at the segment the bucket returned, so a late append of an
ended owner is still refused and a seal at a head behind it is still
answered "behind". An earlier tenure that the sweep emptied is retired as
any emptied tenure is (amendment of 2026-12-06).

A tenure kept for any reason (the segment not returned, other bytes under
its key, a digest name, a bucket that did not answer, a disk that failed)
is judged again a day later. The node judges the oldest 16 tenures of
each app it serves per pass, a pass every ten minutes, so the bucket work
of a store with many tenures is one GET of at most one append's bytes per
tenure and day.

### Why each part

- **The bucket, never the age.** The age only keeps the sweep off a live
  owner's path; it proves nothing. The simulation sweeps with no age at
  all, between any two steps, and every acknowledged write is still
  restored.
- **The last segment, with its bytes.** An owner's uploader and a
  takeover's uploads land a tenure's segments in order, so a tenure's
  last segment in the bucket means every earlier one landed, exactly
  what the owner's own `landed` at that position asserts. The key alone
  would do while generations are never reused (ADR 0054 raises the
  floor before it removes); the bytes also cover an app created again
  whose generations start over, and cost nothing more than the GET.
- **Only up to the segment judged.** An owner that comes back between
  the judgment and the drop appends above it, and those segments are not
  in the bucket yet.
- **A landing, not a removal.** It reuses the transition the store
  already makes crash-safe and the simulation already checks, and leaves
  the tenure's own files where every later call expects them.

### What it deliberately does not do

- **An absent history is not coverage.** An actor whose ownership record
  and history were removed (ADR 0054) has no key to return, so its
  tenures' bytes stay. A removal takes only an actor whose record named
  no witness and no tail, so such bytes are of an earlier tenure whose
  landing was lost; they stay until the app is deleted or the data
  directory is replaced. Reading "no history" as "nothing needed" would
  also drop bytes of an actor whose listing is empty for any other
  reason, a prefix misread among them.
- **A later generation is not coverage.** Rule 6 lets a takeover skip a
  store when the bucket's head is of a later generation, and the store's
  bytes are then read by nobody. But a later generation also follows an
  accepted loss, where the bucket does not hold them, and the sweep
  drops only what the bucket returns. So a tenure whose segments a later
  generation's compaction collected (one retention window, an hour by
  default, after a snapshot above them) keeps its bytes. This is the
  common case for an actor that kept writing after the landing was lost;
  dropping on rule 6 is left for a later change, with its own review
  (since `0.18.1` the ownership record decides: amendment of 2026-12-23).
- **Apps the node no longer serves** are not swept: their bytes count in
  `wasmkeep_witness_orphan_bytes`, as before.
- **No retry on the owner's side**, and nothing new on the wire.

### As built

- The rule's store side is `wasmkeep_cluster::witness::Store::held` and
  `Store::sweep`; the clock, the bucket read and the pass are the
  server's `cluster::witness` (`Witness::sweep_pass`, one task per app's
  runtime). The age is `ClusterConfig::witness_sweep_age`, a day, with
  no flag: tests shorten it, and a shorter age cannot drop anything the
  bucket does not return.
- Exported: `wasmkeep_witness_sweeps_total{outcome}` (`dropped`,
  `not_in_bucket`, `unnamed`, `failed`) and
  `wasmkeep_witness_swept_bytes_total`; the existing
  `wasmkeep_witness_bytes` falls with a drop. A drop is logged at `info`
  with the actor and the bytes.
- **Tested.** The store's unit tests (`crates/wasmkeep-cluster/tests/witness_sweep.rs`):
  a drop leaves the tenure with its landing mark, an append made after
  the judgment is kept, a judgment overtaken by a landing or by another
  tenure of the same name does nothing, a sweep cut at each disk step
  leaves one chain. The node's (`cluster::witness`): nothing is asked
  before the age, a call during the read leaves the tenure, a kept tenure
  is asked again only an age later, a digest name is never asked, a drain
  reports at once after a drop. `sim/tests/madsim_witness_retire.rs`
  sweeps between any two steps with the judgment, the read and the drop
  apart; its mutants of a sweep that does not read the bucket and of one
  that drops past the segment judged leave a takeover that cannot seal
  its tail. On three nodes (`tests/cluster/witness_sweep.rs`, over TLS):
  the issue's sequence (a write held on the witness, the witness stopped
  before its landing, the owner stopped cleanly, the witness restarted)
  is swept once the age passes; an owner cut off with writes held only on
  the witness is judged and kept, and the takeover serves them all.

## Amendment (2026-12-14): the witness named after the restore

An acquisition named its tenure's witness in the record it wrote, from
the peer view of that moment, before the tenure could acknowledge
anything. A view can still list a node whose process is stopping. If the
new owner was then lost before its restore finished, its record named
that node's store, and the takeover turned it into a tail (rule 1). Had
that store been replaced meanwhile (an empty data directory), the
takeover was answered by another store and waited for `wasmkeep actor
accept-loss`, though the tenure had acknowledged nothing (#579). The
rewrite that would have left that store starts only after the restore,
and then waited 10 s more. Built in `0.16`.

### The rule

- **On a node that tends its tenures** (it announces `witness` and read
  the app's floor at `0.13` or above, the floor of the holder's second
  write), an acquisition for a `peer-held` class names **no witness**,
  whatever the gate. The holder names the store it would have chosen by
  the rewrite of an unnamed record (`why="unnamed"`), right after its
  restore is verified: W5's order, so the store has answered `open`
  under the id about to be named before the record names it, and no
  write is acknowledged on it before that write landed.
- **That first rewrite has no wait.** The tend task looks at the tenure a
  second after the restore. The pace of the amendment of 2026-12-07 (the
  first rewrite no sooner than 10 s into the tenure, then at most one in
  5 minutes) counts from that write, as it counted from the acquisition:
  a store lost a minute later is left 10 s into the tenure, not 5 minutes.
  A tenure whose record named no store at its start for another reason
  (no candidate, the gate closed) is tended the same way.
- **Below that floor** no record is written twice, so the acquisition
  names the witness as before. `wasmkeep_cluster::takeover::named_at_acquisition`
  is the rule; the node and the simulation both call it.

A tenure lost before that rewrite leaves a record that names no witness
and carries no tail: the takeover restores from the bucket, which holds
everything the tenure acknowledged (it acknowledged at the bucket only).
A tenure lost after it is the case W1 to W8 already cover.

### Cost

- **One record write per tenure** of a `peer-held` class, and its writes
  are acknowledged at the bucket until that write landed (about a
  second after the restore on a quiet bucket; longer if a write keeps the
  backlog from emptying, W1).
- **"No witness" once more, after the naming** (#681, W4 as amended). W4
  counted the record a tenure acquired with as its one "no witness", so
  a tenure that acquired naming none could never drop the store it named
  later: with one eligible peer (two nodes, or three with one away), the
  first drain of that peer, or its absence for 2 minutes, left it
  `spent`, naming the leaving store. `cluster forget` then refused that
  node, and after an unclean stop of the owner calls answered 503 until
  the store answered or the loss was accepted. W4 now reads: a tenure
  writes each store at most once and "no witness" at most once **in its
  rewrites**. The record it acquired with counts only if it could have
  the bytes of a rewrite. It cannot when its recorded head is set below
  its generation: an acquisition writes an inherited requirement's
  `set-at`, or 0, and every rewrite writes the generation (W7). So one
  rewritten "no witness" never has the acquired record's bytes, and a
  late copy of the first rewrite, conditioned on the acquired record,
  never lands on it. Two rewritten ones would have the same bytes
  whenever nothing was acknowledged between them, so the second is still
  refused (`spent`). `Named::acquired` takes the acquisition record's
  `set-at` into account (an acquisition record that is not set below its
  generation still counts, and debug builds assert it never happens;
  release builds report it, amendment of 2026-12-18).
- Mixed versions: a node of `0.15` beside one of `0.16` names at
  acquisition; both records are ones every release since `0.13` reads and
  writes. Nothing on the wire or in a format changes.

### Tested

`sim/tests/madsim_witness.rs`, the rewrite part, gains two cases. The
first (#681): a tenure acquired with no witness names one after its
restore, with the first try of that write still in flight; the store
leaves and the tenure writes "no witness"; another store is named, its
first try in flight too, and leaves with nothing acknowledged since:
the tenure is spent, no late copy lands on its record, and the takeover
seals the store the record names. Its mutant writes "no witness" a
second time, and the late copy of the write conditioned on the first
lands on it (caught on every seed). On three nodes
(`tests/cluster/witness_rewrite.rs`, over TLS), with one node stopped,
the only peer is asked to drain and the holder's record then names no
witness, in the same tenure; with the acquired record counted, it keeps
naming the draining node. The second simulation case is the case of the
issue: a node stops, the owner acquires while its view still lists it
(the real choice gives that node's store), that store is replaced, and
the owner stops before its restore is verified, after it and before its
first rewrite, or after naming a store chosen over the stores there are
then and acknowledging on it; the takeover serves every acknowledged
write in each. Its mutant names the witness at acquisition and is caught
as a takeover that never serves; with the rule as it was, the case fails
the same way. On three nodes (`tests/cluster/witness_rewrite.rs`, over
TLS): a tenure acquired while every peer's store is the one it had, its
restore held, its owner cut off, then both other nodes' data directories
replaced, is served by the takeover with no `accept-loss`; with the
witness named at acquisition it waits.

## Amendment (2026-12-15): the sweep in steps, on every segment

Two follow-ups to the sweep of 2026-12-12 (#620, #621), and why a third
(#622) is not built. Built in `0.16`. Nothing new on the wire or on disk:
a store of 0.15 and one of 0.16 hold the same files, and a sweep cut short
by a stop leaves what a landing told at some segment leaves.

### The invariant

A sweep drops a segment only if the bucket holds it: the last segment
held with its very bytes, each earlier one listed. Its landing mark never
passes such a segment. So no restorable generation, and no takeover of
the tenure, needs what the sweep dropped: a takeover that seals the
tenure lists a head at or above the mark, and a live owner's later
segments are above the segment judged, which is never passed.

### Every segment, not the last alone (#621)

The rule of 2026-12-12 judged a tenure on its last segment: the bytes
under its key in the bucket. That was sound because every writer lands a
tenure's segments in order (the owner's uploader one at a time from its
queue's front, stopping at the first failure; a takeover's uploads one
after another, stopping at the first that fails), but nothing checked it.
A writer that landed a later segment before an earlier one (a parallel
uploader, a tool) would let the sweep drop the earlier one, which the
bucket never held; a takeover whose listing ends at that gap would then
be told "behind" until the loss is accepted.

Now the sweep also lists the actor's history: its segment keys from the
tenure's first held segment to its last held one, every generation's, at
most 9,192 keys. The store then drops a held segment only if:

- **the segment judged**: the bucket returned its very bytes, as before;
- **each earlier segment**: its key is listed.

A listing cut short, or one that fails, shows less and keeps bytes; it
never drops any. In-order landing is still what the uploaders do (it is
stated at both); the sweep no longer rests on it.

The listing is of keys only, and keys can come from another lineage: a
whole-app restore writes an archive's segments and snapshots under the
app's keys with their generations unchanged, and keeps the stores'
tenures. So a foreign archive can list earlier segments of a tenure that
never landed them. That alone drops nothing: the last segment still needs
the same bytes, and below it a tenure's chain is one owner's.

### Not built: a snapshot as coverage (#622)

A periodic snapshot's collection removes every segment below it and keeps
the segment at its own position. So a tenure whose owner went on writing
after its store missed the landings has its segments collected within a
retention window, and the store keeps them for good. Two ways to show
them, both rejected for now:

- **A snapshot of the tenure's own generation above them, with its own
  segment listed.** Within one lineage it shows that no restore needs the
  segments below it: one owner writes a generation, and a hold that
  snapshots without writing does so at the head it restored. Across a
  whole-app restore it does not: the restored archive may be of another
  lineage (an app's history copied from another prefix), its snapshots
  keep their generations, and the stores keep their tenures. A tenure
  holding segments that never landed could then see a foreign snapshot of
  its generation above them and drop the only copy, with no bytes to
  compare.
- **A later generation's head** (rule 6). It does not tell "the next
  tenure restored over these bytes" from "a loss was accepted and the
  next tenure started without them": dropping on it would remove the only
  copy after an `accept-loss`.

Either needs more than the bucket shows today: a record in the bucket of
which generations an `accept-loss` gave up (a format change), and a
restore that makes every store forget the app's tenures (or records the
restore's lineage). Until then such bytes stay. (The bucket did show more
than this section looked at: the ownership record. Amendment of
2026-12-23.)

### In steps (#620)

The drop ran under the store's lock for the whole tenure, a remove and a
directory fsync per segment (up to 8,192): seconds for a large tenure,
during which every app's appends on that store missed the owner's one
second answer wait. Since #680 that section runs on a blocking thread;
the lock was still held across it.

Now a call of `Store::sweep` drops at most 64 segments: up to an
intermediate one, with a landing mark there, then the next call. The
node lets the store's lock go between two calls, pausing 2 ms so a
waiting call gets it, and stops if a call came about the tenure in
between (an owner or a takeover at work on it); the next pass judges it
an age after that call. Between two steps the tenure is exactly what a
landing told at that segment leaves, which every call and the store's
opening already handle:

- an owner that came back appends above the head, as after a landing;
- a takeover's seal at a head behind the mark is told "behind" (its
  listing is behind the bucket, which holds the segment at the mark); at
  or above the mark it gets everything above its head;
- a stop between two steps opens with the mark where the last step left
  it, and the files at or below it removed.

Each step judges again from the start: the tenure is still the one judged
(not forgotten and known again since, an app created again), still holds
the segment judged, and the bucket still shows every segment held up to
it. The metric and the log line count a tenure once a pass, with what
all its steps dropped.

### As built

- The rule is `wasmkeep_cluster::witness::Store::sweep` (`Shown`: what
  the bucket returned and listed; `Swept::More` for a step with more to
  drop); the listing is the server's `Cluster::witness_sweep_read`, the
  steps `Witness::sweep_pass` (`SWEEP_STEP`, 64).
- **Tested.** The store's unit tests (`crates/wasmkeep-cluster/tests/witness_sweep.rs`):
  steps that each leave a landing mark, with an append, a seal behind the
  mark and a crash between them; a step after the tenure was forgotten
  and known again, or landed past the segment judged, drops nothing (and
  its mutant, a step that does not judge again, drops the new tenure's
  bytes); a tenure whose earlier segment is not listed is kept whole; a
  snapshot above missing segments, of the tenure's generation or a later
  one, shows nothing; a sweep in steps cut at every disk step leaves a
  suffix on one chain. Each of these but the mutant's failed with the rule
  of 2026-12-12, and the snapshot case with a draft that took a
  same-generation snapshot as coverage. The node's (`cluster::witness`):
  a tenure of 129 segments is dropped in three steps, another tenure's
  append answered between them, and an owner's call between two steps
  stops the sweep (both failed with the tenure dropped under one turn of
  the lock); the listing and the read under the prefixes `""`, `p` and
  `p/`, from the first held key to the last held, and never a sibling
  actor's history.
  `sim/tests/madsim_witness_retire.rs` adds, in some runs, a writer that
  lands a segment before the one below it, snapshots and their immediate
  collection, accepted losses, steps of one or two segments with anything
  between them, and a check that a sweep never drops a segment the bucket
  never held. Its mutants of a sweep on the last segment alone and of one
  that takes a later generation's head as coverage are caught; with the
  rule of 2026-12-12, the real store fails that check. A schedule (one
  step, then the app created again with a tenure of the same name, then
  the next step) catches the mutant of a step that does not judge again.

## Amendment (2026-12-18): what W4 after the restore leaves

Three follow-ups to the amendment of 2026-12-14 (#684). Nothing changes on
the wire, on disk or in what a node writes.

### The residual, stated

A tenure writes "no witness" at most once in its rewrites. So after that
one "no witness", a tenure that names a store it has not named yet, and
then sees that store leave with no other to name, is `spent`: it keeps
the record that names the leaving store. While it does, `wasmkeep cluster
forget` refuses that node, and if the owner then stops uncleanly, calls
answer 503 until that store answers again or the loss is accepted. It
takes two stores lost under one tenure (one dropped to "no witness", a
new one named and lost too), whatever the cluster's size. Since a
tenure names each store at most once, the second must be another store:
with one eligible peer, that peer coming back under a new store id (its
data directory emptied) after the first loss, and then leaving too. Moving the
actor (`wasmkeep actor move`) or letting it hibernate ends the tenure,
and the next one starts fresh. `docs/cluster-operations.md` tells an
operator the same.

It stays: closing it means a second rewritten "no witness" whose bytes
differ from the first's, which needs a field that changes between them
(a counter in the record, a format change) or a rule that the second is
written only once something was acknowledged in between, which the
tenure does not track. Neither is worth a format change for a case that
needs two losses under one tenure.

### The fallback made visible

`Named::acquired` relies on the acquired record being set below its
generation. Every acquisition writes an inherited requirement's `set-at`,
or 0, and a requirement was set by an earlier tenure, so it always is;
debug builds assert it. That rests on the app's follow gate, not on the
local evidence's rules: on a node that follows its app (started with
`--app`), no actor is acquired while the app was deleted, or
created again since this node prepared its local files, or not checked for
that since its lease was last valid (`Cluster::app_refusal`, the follower's
`still_ours`), so local evidence of a dead incarnation never meets a
recreated app's record. A release build that met one that is not would
count that record as the tenure's "no witness", #681's symptom. It is
now reported before the assertion (`Owners::with_report`,
`OwnersEvent::AcquiredNotSetBelow`): the node counts it in
`wasmkeep_witness_acquired_not_set_below_total` and logs a `WARN` line
with the record's key, its generation and its `set-at`. It refuses
nothing: the record written is sound, only the tenure's choices narrow.

### The critical bytes, simulated

The case of 2026-12-14 acquires at generation 1 with an unknown head, so
its "no witness" differs from the acquired record in the head too.
`sim/tests/madsim_witness.rs` gains the case where `set-at` is the only
line apart: a first tenure acknowledges at the bucket and is released, a
takeover inherits that known head (set in generation 1) and names no
witness, names a store after its restore with the first try of that
write still in flight, and writes "no witness" when the store leaves with
nothing acknowledged. The case checks that the two records differ in the
`set-at` line alone, that the late copy never lands, and that the next
takeover serves every acknowledged write. Its mutant, a rewrite that
keeps the acquired `set-at`, writes the acquired bytes again, and the
late copy lands on them: caught on every seed. The node's unit test
(`node_lease::tests`) checks the report and the fallback.

## Amendment (2026-12-23): a tenure its record shows over

What the sweep still kept for good (#622). Built in `0.18.1`. Nothing new
on the wire, on disk or in the bucket.

### What went wrong

An owner writes at the level; the witness misses the landings (it was
restarting); the owner stops cleanly, or goes on writing in this tenure or
a later one. Within a retention window (an hour by default) a snapshot
above those segments collects them. The sweep came a day after the last
call, asked the bucket for segments that were gone, and kept the bytes:
for good, since they never come back. They count against the store's 256
MiB. A node restarted more often than daily never swept at all.

### The rule

A sweep first reads the actor's ownership record, one GET. The tenure of
generation N is **over** (`takeover::tenure_over`) if:

1. **it ended**: the record is of a later generation, or is of generation
   N and names nobody (the tenure's own release);
2. **and nothing of it is owed**: the record carries no witness and no
   tail of generation N or below.

A tenure of an actor that has **no record** is over once the app's
generation floor (ADR 0045) is at N or above (`takeover::removed_over`), on
the ground given under "An absent record" below.

Then what the store holds of it, up to the segment judged, goes as a
landing told there would have dropped it: the mark first, in steps, each
step checking that the tenure is still the one judged. Otherwise the
history is read, as before.

### Why it is sound

A store's bytes have one reader: the seal of a takeover whose record
carries that tenure as its tail. So they are needed exactly as long as a
record may still carry it. A record loses the pointer in three ways:

- **the backlog landed** (rule 5): every write acknowledged on the store is
  in the bucket, or was until a compaction replaced it by a snapshot that
  contains it;
- **a takeover resolved the tail** (rules 2, 3 and 6), its restore verified:
  the same;
- **an operator accepted the loss**: `wasmkeep actor accept-loss` says that
  it gives the writes up and cannot be undone. Nothing can seal them after
  it, with or without their bytes. **This reverses the amendment of
  2026-12-15**, which kept such bytes as "the only copy" of those writes. A
  copy that nothing can read protects nothing; it only takes the room of
  writes that can be. The metric and the log tell such a drop apart, while
  the record still shows the loss (its head unknown, until a later hold is
  verified and released).

And it never gets it back. A record's pointer is only ever copied from the
record before, or names the writer's own generation; generations only rise;
every write of a record is conditional on the version read. So the answer
"over" stays true, however long the sweep then takes. The read of the
record is a strongly consistent GET, as for ownership (ADR 0035); one that
returned an older record would show less, or something as final.

The two things the section "Not built" asked for are not needed:

- **which generations an accepted loss gave up.** What tells "restored over
  these bytes" from "started without them" does not change who may still
  ask for them: nobody, in both. The listing alone cannot show that (a
  later generation's head, seen without the record, stays a mutant that
  the simulation catches); the record does.
- **the lineage of a whole-app restore.** The rule compares nothing with
  the history, so a foreign archive's keys show nothing. The restore
  removes every ownership record: while one is absent, nothing is over.
  The actor's next record is of a generation above every earlier one, since
  the restore raises the app's generation floor above them all (ADR 0045),
  over a state it replaced on purpose. "Later" means "over" only because no
  generation is used twice, and for an actor without a record that rests on
  the floor alone. A restore that is only prepared,
  or is called off, leaves the records, and their tails, as they are.

**An absent record.** A tenure at N began under a record at N. If the actor
has none now, that record was taken away, and its pointer with it: the next
one is written over nothing and carries no tail. So the absence, once, is
enough in principle. Who takes a record away: a removal (ADR 0054), only
over a record with no pointer; a whole-app restore; a delete of the app.
The floor is asked for as well, as a second sign that the state was removed
and is not merely read in the wrong place: a removal raises it to the
record's generation before it writes its mark. The cases that could make it
wrong do not:

- a removal in progress: its mark, or still the record, is there, and is no
  absence;
- a floor raised by another actor's removal while this one lives: this
  one's record is there. One that cannot be read is not absent, and keeps
  the bytes (the simulation catches a sweep that confuses them);
- a restore: no record is left, and the state is replaced on purpose;
- an actor back since: its record is there, of a generation above the
  floor of its removal.

**Of this bucket, and twice.** A store is on the node's disk, and outlives
the bucket it was filled from. Every other ground reads something that names
the tenure; an absence is also what any other bucket shows, one with the
same app and a high enough floor included. So this ground takes the guard of
the local reclaim (ADR 0054, amendment 25), its marker included: the bucket
root is the one the marker names, by its place and its own id, its
generation floor never went down, and the tenure began (its `base` file)
after the marker's time; the node's lease is valid; and the app is not
deleted, restoring, or of another epoch. A change of root dates the marker
again, after every tenure on the disk. Those stay, whatever the new root
shows, and so do the ones from before the marker was first written. A bucket
cloned outside WasmKeep carries the same id, as for the reclaim.

One absence is not enough either: the record must be absent again at the
next judgment, an hour later at least.

**Names held by a digest.** A witness holds an actor whose key has an escape
(a capital, `:`, `@`, a space, an accent) or was shortened under a digest of
its name, and the owner's call carries nothing else. Its record cannot be
read from that. But the key gives the digest: an escaped one decodes to the
name, and a shortened one ends in the same digest. So the sweep lists the
ownership records of the class for the digests due, once for all of them:
100 list requests a pass at most, from where the last pass stopped, until
all are found. A name found is kept in memory while the store holds bytes of
the actor, and its tenures are judged like any other. A digest that a whole
listing did not show is looked for again a day later. Two such listings,
both begun with the tenure on the store, stand for the two absences, if
they met no key this version cannot read; the same guard applies. Nothing of this is new on the wire
or on disk, so it also covers what an older owner or store left. A store
with no such tenure due lists nothing.

These tenures wait apart: only a tenure that can be judged takes one of a
pass's 16 places.

**What keeps the bytes**: a tenure still held, whatever its owner has told;
a tail not resolved, in whatever later record carries it; a record that
cannot be read, or a removal's mark; no record without the ground above; a
record below the tenure's generation (another incarnation's); a bucket that
does not answer; an app this node no longer serves.

**The age is an hour**, not a day. The safety never rested on it, and a node
restarted daily now sweeps. A tenure kept is asked about again an hour
later: one GET, a listing and at most one more GET, at most 16 tenures
every ten minutes.

**Told apart.** `wasmkeep_witness_sweeps_total{outcome}`: `over` (by the
record), `loss_accepted`, `removed`, `dropped` (by the bucket, as before).
`wasmkeep_witness_name_list_pages_total` counts the list requests for
digests.

A bucket put back by hand to an earlier state, ownership records included,
can name a tail whose bytes were swept since, as it could since `0.15`:
the takeover is told "behind" until the loss is accepted.

### Tested

- `takeover::tests::a_tenure_is_over_once_the_record_moved_on_and_points_at_none_of_it`:
  the rule, each condition alone; and the floor's, beside it.
- `cluster::witness::tests::a_tenure_whose_segments_were_collected_is_swept_by_its_record`:
  the node's pass over a bucket where a later compaction left only its
  snapshot, for each kind of record, under each prefix. With the rule of
  `0.16` the two that are over were kept.
- `cluster::witness::tests`, on digests: names of each kind found in one
  listing, a page at a time, under each prefix; no listing at rest; one that
  fails goes on; two that missed an earlier tenure say nothing of a later
  one; tenures not found leave the 16 places to the others. On an absent
  record: another bucket with the same app and a floor takes nothing that
  began before; nor does this one without a valid lease, under a restore's
  fence, below the removal's upgrade floor, or with a floor gone down.
- `tests/witness_sweep.rs`: only up to the segment judged; a tenure of the
  same name known again is left; cut at each disk step.
- `tests/cluster/witness_sweep.rs`, on three nodes: a landing lost, the
  segments collected, the witness back: swept. An owner cut off with
  writes only on the witness: kept, and served by the takeover.
- `sim/tests/madsim_witness_retire.rs` models the record. With the real
  rule, a sweep drops nothing the bucket never held but what an accepted
  loss gave up, every restore covers every acknowledged write, and once the
  last tenure is released a sweep empties the store. Caught: a sweep that
  reads no record (it leaves bytes for good), one that ignores the tail,
  one that takes a tenure still held as over, and one that takes a record it
  cannot read for a removed one.
- `sim/tests/madsim_witness.rs`, on the records the real `Owners` write,
  after every takeover, release and rewrite: a tenure with an acknowledged
  write that no restore of the bucket reaches is never over.

## Amendment (2026-12-24): snapshots under steady writes

**What went wrong.** A periodic snapshot was taken at an event's end, and only on an
empty backlog. Right after a write, the write's own segment is still on its way to
the bucket. So an actor that only writes took a snapshot only by chance: at a write
that the bucket had before the witness answered, or that waited for the bucket. In
between, its history was neither compacted nor collected, and a takeover replayed
hundreds of segments, up to 1,140 in one test, where other classes replay about 64.

**What the empty backlog stood for.** The head is what the *witness* acknowledged. A
snapshot at a head whose segment the bucket does not have would break one rule that
restores and collections rest on: a snapshot at *P* has its segment at *P* ([ADR
0012](0012-bucket-garbage-collection.md), [ADR
0035](0035-a-recorded-head-on-hand-over.md)). Segments after *P* take nothing from it:
the uploader lands them one at a time, in order.

**The rule.** At an event's end, once 64 segments are behind, the database is copied
at the head *P*, which the witness acknowledged. Off the actor's path, the copy is
encoded, waits until **the bucket has this tenure's segment at *P***, and is then sent.
A collection below *P* follows once it is acknowledged, wherever the head is by then.

- *The signal is the landing,* never the acknowledged head. Uploads that stopped, a
  hold that ended, or 10 s without the landing give the snapshot up: nothing is sent,
  and the next try waits as after any that failed (30 s, and more segments).
- *The hold is looked at again* right before the request and after it, and before each
  batch of the collection. One already sent may land late: a delete owes its second
  erase for that ([ADR 0028](0028-actors-that-end.md)).
- *A wait that is given up is a failed try,* cancelled or out of time: the next one
  comes 30 s later at the earliest. Where the segment at *P* always takes more than
  10 s to land, every try fails, and the actor is snapshotted as before this
  amendment.
- *A move, a drain, a stop or a reset gives up the wait* at once. One upload runs at a
  time for an actor, and is waited for as a batched hold's is
  ([ADR 0034](0034-batched-plain-writes.md), section 7).
- *The copies that wait have 64 MiB on a node,* taken before the copy. Without room
  there is no copy and no wait: the snapshot stays due, and is not counted as a failed
  try. A larger database takes all of it, so it is copied when no other is. Once
  encoded, a copy keeps only what it holds. An event that finds no room and an empty
  backlog takes the snapshot itself, as before: so does a tenure whose level ended.
- *Beside a live node older than 0.18.5,* nothing changes: the snapshot waits for an
  event that finds the backlog empty. More snapshots in a tenure mean more recorded
  heads collected by their own holder, and such a node refuses those actors for good
  (ADR 0035, amendment of 2026-12-24). The versions are those of the node's view,
  looked at before the copy and again before the collection.
- *A removal owes nothing for a late snapshot.* It takes only a record that names no
  holder and was not written for the age of ended records, 24 hours. A request of an
  earlier hold began before that hold's release, so it landed or died long before
  ([ADR 0054](0054-ownership-records-that-are-removed.md), section 1). The hold of the
  removal itself runs no event, so it starts none.

**What it costs the writer:** the copy (a checkpoint and one read of the file) every 64
segments, as in a strict class, and no wait for the bucket, which a strict class has.
A bucket slower than the writes for longer than 10 s gives no snapshot, as before.

**Not taken.** *One write that waits for the bucket, every 64 segments:* it would wait
for the whole backlog, then for the snapshot's upload, in the mode chosen for its
latency. *A gate on the upgrade floor:* it names 0.18, not 0.18.5.

**Checked by** the tests of `replica/tests/peer.rs` (the wait, a second snapshot in the
same tenure, a cancel, a lapse right before the request, the time limit, the room), those of
`tests/cluster/witness_rewrite.rs` (also beside a node of 0.18.4), and
`sim/tests/madsim_witness.rs`: a tenure whose backlog is never empty, stopped at any
point. A snapshot sent at the acknowledged head is caught.

## Amendment (2026-12-25): writes owed come home without a call

Built in `0.19.1`. Nothing new on the wire, on disk, in the bucket or in what a
takeover does.

### What went wrong

Three nodes stopped cleanly while the bucket was slow. The owner's stop ended
"not complete", with acknowledged writes on its witness alone. All nodes started
again, and nothing happened: only an event starts a takeover, and nobody called
the actor. Its last writes stayed on one disk for as long as nobody did, and the
loss of that disk would have lost them, though the promise is that one node lost
loses no acknowledged write. The same holds for an owner that was killed.

### The rule

The node with the store looks at its own tenures that hold bytes, twice in 15 s.
For one that nobody called about for 15 s it reads the actor's ownership record,
one GET. It starts the takeover if

1. the record points at this store for this tenure (`takeover::owed_to`): the
   next taker will ask it, whoever that is;
2. no live node holds the actor, and none is taking it here;
3. no request to delete or to restore the actor is pending.

It then takes the actor as an operator's move to this node would, and lets it go
once the takeover has restored it: by then the bucket has the writes. While this
node drains, a peer is asked to take it, since a drained node's directory goes
next. Four at a time in the process, whatever the number of its apps, the longest
quiet first.

A tenure is let go for good only where the record proves that nobody will ask for
it: the record is gone, of a later generation, or the tenure's own release, and
points at none of it. One that cannot be read, or is older than the tenure, is
read again later.

An actor that the store holds by a digest is looked for in a listing of its
class's records, as the sweep does, only once its tenure was quiet for five
minutes: a live owner on a slow bucket is quiet for a while too, and the listing
is of the whole class.

A look that finds a live owner comes again after 15 s, then each time after twice
as long, up to a minute. One whose takeover failed (the bucket slow, the owner's
lease not ended) comes again the same way, up to five minutes.

### Why it is sound

It decides nothing about ownership. The acquisition is the ordinary conditional
write, with the evidence it needs that the owner is gone, so of two takers, or of
a taker and the owner that comes back, one wins; the takeover reads in the order
it always did, and one cut short keeps the tail. An accepted loss leaves no
pointer in the record, and none comes back (amendment of 2026-12-23), so those
bytes never start one. The simulations of the takeover, whose cases are the
witness as the taker, two takers at once, the owner's late uploads, a taker
stopped half-way and an accepted loss, cover what it starts as they are.

A take asks first whether the bucket has anything of the actor. It always does
when a witness holds writes of it: a new actor's first snapshot is in the bucket
before its first event runs, though its record can name a witness earlier.

### By when

15 s of quiet, half of that to the next look, and the owner's lease and grace,
which run beside them: well within a minute with a bucket that answers. The
quiet time leaves an owner that restarts, or a caller, the time to do it first.
A thousand actors came home within some seconds on a bucket in memory; on a real
one each takes about ten requests one after another, so some minutes.

### What an operator sees

A line for each actor brought home, `wasmkeep_witness_owed_total{outcome}`, and
`wasmkeep_witness_owed_oldest_seconds`: 0, or how long the oldest writes are owed
since a first try failed. After ten minutes the line of a failed try is a
warning. `cluster verify` still ends with 0 for an actor whose witness is live:
the bucket does not tell a witness that started a moment ago from one whose tries
fail. Neither the record nor the node's lease says since when a node runs, and
the record is written again at each try. Its text says where to look.

### What is left

- **An actor whose name is so long that its keys hold a digest of it** (over
  about 200 characters as the keys encode it): no key tells its name, so nothing
  can be started for it. The witness says so once, and the next call to the actor
  brings the writes home.
- **An older copy of the node's own disk** answers without the newest writes, as
  it did for a call; now it does within a minute of the node's start.
- **A node that has the store but no longer serves the app or the class** starts
  nothing.
- **Between the owner's stop and that takeover** the writes are on one disk.

**Tests:** `tests/cluster/witness_owed.rs`, on three nodes: all stopped with a
slow bucket and started again, nobody calling; the owner back and two takers at
once; the witness lost between its acquisition and its uploads; an accepted loss;
many actors, some held by a digest; a witness that drains.

## Not settled

1. Whether the estimate should be replaced by a prototype of the append
   call before the decision, if the numbers land within 20 % of the
   threshold. The estimate leaves out the witness's own queueing under
   load and counts a hop's checks that an append might not need.
2. The backlog's bounds: closed by the amendment of 2026-12-01.
3. Which classes use the level: closed by the amendment of 2026-12-01.
4. Where the traces go during the cells: the exporter needs a collector
   each node can reach without a change to the machines' network rules.
5. The second condition of section 1 (a third of the delivery p99) is
   this record's addition to the threshold the roadmap implies. It can
   turn a yes into a no, so it is confirmed or dropped before the run.
