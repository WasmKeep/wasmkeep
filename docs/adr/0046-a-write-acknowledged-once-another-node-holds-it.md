# 0046. A write acknowledged once another node holds it

- Status: accepted (2026-11-30), not built. **Measured first, designed
  second.** Measured on 2026-11-28 (section 2): both conditions are met,
  and the answer is to build in `0.11`. Section 1 was written before the
  run. Statements marked
  *(inferred)* were not read in the code.
- Milestone: `0.10.0` for the measurement and this record; the build in
  `0.11`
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

**The answer** is one of: build in `0.11`; do not build, and say what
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

**Second condition:** met. The strict p99 of 731 ms (the room alone 754 ms) is above the delivery p99 divided by three, 244 to 289 ms. The strict p99 is 0.84 to 1.0 times the delivery p99, so the room's tail is made of durable uploads.

**The answer: build in `0.11`.**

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
picks no other witness until it acquires again. A tenure without a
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
with a new option, or a class left on the default, keeps the strict
one. An app that needs the bucket for one write in such a class asks
for it by name. No call silently means less than it did.

### 3.6 Gates

Three new forms, so three rows in `upgrade::FORMATS`, all behind the
floor of the minor version that introduces them and a new capability
word:

- the ownership record's new version (the witness);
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

## Not settled

1. Whether the estimate should be replaced by a prototype of the append
   call before the decision, if the numbers land within 20 % of the
   threshold. The estimate leaves out the witness's own queueing under
   load and counts a hop's checks that an append might not need.
2. The backlog's bounds.
3. Whether a batched class (ADR 0034) may use the level, or only
   durable calls.
4. Where the traces go during the cells: the exporter needs a collector
   each node can reach without a change to the machines' network rules.
5. The second condition of section 1 (a third of the delivery p99) is
   this record's addition to the threshold the roadmap implies. It can
   turn a yes into a no, so it is confirmed or dropped before the run.
