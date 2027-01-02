# 0046. A write acknowledged once another node holds it

- Status: accepted (2026-11-30) and built; a class opts in with
  `writes = "peer-held"`. **How it works now is in
  [Witnesses](../protocols/witnesses.md)**: the rules, the order of steps, the bytes,
  and each failure case with its test. This record keeps why it was built, and the
  measurement that decided it.
- Milestone: `0.10.0` for the measurement and this record; built in `0.12`
- Follows: [ADR 0007](0007-replication-protocol.md) (replication),
  [ADR 0020](0020-one-lease-per-node.md) (ownership records),
  [ADR 0034](0034-batched-plain-writes.md) (write modes per class),
  [ADR 0035](0035-a-recorded-head-on-hand-over.md) (the recorded head),
  [ADR 0043](0043-rolling-upgrades.md) (gates),
  [ADR 0044](0044-traces.md) (the spans measured here), and
  [What saved means](../build/what-saved-means.md)

## Context

In a cluster, `exec-durable` returns once the write has reached the bucket while the
node still holds the actor. This is the **strict** acknowledgement. Its latency is a
bucket write's, and its tail is the bucket's tail.

A second node is usually much closer than the bucket. A write could be acknowledged
once another node has it on disk, and reach the bucket a moment later. That is a weaker
promise, bought for speed. It has a new failure case (two nodes lost together) and a new
step in every takeover. So it was to be measured first, with the threshold fixed before
the run.

## The measurement, as fixed before the run

**Compared,** for one durable write:

- **Strict:** the duration of the `bucket` span of the upload that the acknowledgement
  waits for.
- **Peer-held, estimated:** a round trip between two nodes on the cluster port, plus one
  fsync on the second node. The round trip is a `hop` span less the receiver's own span
  for that request. The fsync is one hour of 4 KiB appends on each node's disk, each
  followed by an fsync.

The estimate for a percentile adds the two parts at that percentile. That overstates it,
on purpose.

**Cells:** the release's exit cell (4,500 clients at 10 messages/s), and a counter cell
(one actor per client, each request one durable write), 900 s each, on three nodes and a
real bucket. A hold counts only on an ordinary bucket: at most 2.5 % of small writes over
1 s, and a p90 of at most 600 ms.

**Threshold:** build only if, in both cells, the estimate is at most half the strict
acknowledgement, at p50 and at p99.

**Second condition:** in the exit cell the strict p99 is at least a third of the delivery
p99. Otherwise halving it would not move what a user sees.

## Results

Run on 2026-11-28 with WasmKeep 0.9.2, on three small nodes and a real bucket in the same
region, with every trace sampled. Both holds were valid.

| | p50 | p99 | p99.9 |
|---|---|---|---|
| Fsync, slowest node (72,000 samples per node) | 1.18 ms | 2.34 ms | 6.13 ms |

| Cell | Samples | Strict p50, p99 | Estimate p50, p99 |
|---|---|---|---|
| Exit | 4,295 uploads, 164,815 hops | 86.4 ms, 731.2 ms | 9.8 ms, 32.0 ms |
| Counter (90 writes/s) | 82,415 uploads, 53,975 hops | 60.7 ms, 764.7 ms | 1.9 ms, 4.5 ms |

- **First condition:** met in both cells, at p50 and at p99.
- **Second condition:** met. The delivery p99 was 733 to 868 ms, so the room's tail is
  made of durable uploads. But the room and its pusher are batched classes. The build
  does not use the level for these, so it helps the counter cell only.
- The exit cell stayed under the 10,000 strict samples asked for, since its writes are
  batched.
- Not covered: the witness's own queue under failures, and another bucket class.

**The answer: build.**

## Decision

Another node, the **witness**, holds the write's bytes in a file, synced, and has
answered. The write is acknowledged when the witness has answered **and** the owner still
holds the actor. The owner uploads to the bucket as before, in order, right behind.

- **One witness for each tenure,** named in the ownership record, so that whoever takes
  over knows whom to ask.
- **A takeover seals first.** The witness then refuses anything more of the old
  generation, and returns what it holds. The new owner uploads that, then restores. So a
  write of a lapsed owner is either in the sealed tail, or was never acknowledged.
- **When the witness does not answer a takeover, the actor waits,** until it answers or
  an operator accepts the loss. This keeps the promise and gives up availability after a
  double failure. The other choice, to go on after a deadline, was not built.
- **By class, never by call.** `exec-durable` in such a class returns at this level.
  `storage.flush` still means the bucket. No call silently means less than it did.
- **Batched classes do not use it.** They have two positions and one segment in flight.
  Joining the two needs a design of its own, and a batched flush was not measured.

## Later decisions

The date, or the name, is what code and tests use. The full texts are in Git, in this
file at the tag `v0.19.0`.

| Name | Decision, and why | Now in |
| --- | --- | --- |
| 2026-12-01, the backlog | At most 4 MiB and 2 s ahead of the bucket for an actor. On an ordinary bucket an older backlog means an actor that writes faster than it uploads, and then the bucket's own latency is the honest answer. | [Writing](../protocols/witnesses.md#writing) |
| 2026-12-01, "the second amendment", rules 1 to 7 | Version 3 of the record, with a witness and a tail. Without the tail, a new owner that died before its upload lost what the witness held, with one node lost at a time. | [Taking over](../protocols/witnesses.md#taking-over) |
| "The store id" | A node back with an empty disk is another store | [On the witness's disk](../protocols/witnesses.md#on-the-witnesss-disk) |
| "The gate opened" | How a class opts in, and what refuses a deploy | [When a class may use it](../protocols/witnesses.md#when-a-class-may-use-it) |
| 2026-12-06 | When a store forgets a tenure: it kept files for every tenure that ever named it | [When a store forgets](../protocols/witnesses.md#when-a-store-forgets) |
| 2026-12-07, "the holder's second write", W1 to W8 | A tenure gets the level back without being released. Before, every tenure whose witness had restarted was strict until its actor slept. | [Getting the level back](../protocols/witnesses.md#getting-the-level-back) |
| 2026-12-12 | A store sweeps what no owner reported (#550) | [When a store forgets](../protocols/witnesses.md#when-a-store-forgets) |
| 2026-12-14 | The witness is named after the restore (#579). A record named a store before anything was acknowledged on it. When that store was replaced, a takeover waited for nothing. | [Naming the witness](../protocols/witnesses.md#naming-the-witness) |
| 2026-12-14, W4 | "No witness" may be written once after the naming (#681): with one possible peer, a tenure could not drop a store that left | W4 in [Getting the level back](../protocols/witnesses.md#getting-the-level-back) |
| 2026-12-15 | The sweep checks every segment (#621), in steps (#620) | [When a store forgets](../protocols/witnesses.md#when-a-store-forgets) |
| 2026-12-18 | Two stores lost under one tenure stay a limit (#684) | [Known limits](../protocols/witnesses.md#known-limits) |
| 2026-12-23 | The sweep asks the ownership record first (#622). Segments collected since were kept for good. | [When a store forgets](../protocols/witnesses.md#when-a-store-forgets) |
| 2026-12-24 | Snapshots under steady writes: a takeover replayed up to 1,140 segments, where other classes replay about 64 | [Writing](../protocols/witnesses.md#writing) |
| 2026-12-25 | A witness starts the takeover of an actor whose owner is gone. Acknowledged writes stayed on its disk alone for as long as nobody called the actor. | [Without a call](../protocols/witnesses.md#without-a-call) |
| 2026-12-26 | An owner that gives an actor up keeps what it had acknowledged on the witness, for its own next takeover. With the witness dead, the actor was down though its owner lived and had every write. Keeping the actor instead, and sending on, was rejected: it changes the path of every write, and does not help when the lease runs out too. | [When the owner lives and the witness does not](../protocols/witnesses.md#when-the-owner-lives-and-the-witness-does-not) |
| 2026-12-27 | A store whose disk is put back from an older copy is found out by its own lease, before it answers (#1046). The copy has the right id, so a takeover was answered without the newest writes. Counting the openings was rejected: a copy is nearly always taken while the process runs. The number goes out with the lease that is written anyway, so changes of the last 2 s are not covered, and after a start those until the second write of the lease, since a process draws its first number only once its first write was acknowledged; closing that takes a write to the bucket before "held", which is what the level avoids. | [An older copy of the disk](../protocols/witnesses.md#an-older-copy-of-the-disk) |
| 2026-12-28 | A store keeps 4 MiB for landings and seals, and holds nothing new without them (#1154). On a full disk neither could be written, so nothing was ever freed and takeovers waited. One reserve for both, since both write a few bytes; given back by the operation and not by the file's name, since an append writes a `base` too. | [A full disk](../protocols/witnesses.md#a-full-disk) |
| 2027-01-01, the record before the actor runs | An owner that takes its actor again from its own copy writes its record anew, without the tail, before the actor runs, if it had asked the witness to hold a write that was not acknowledged. It wrote it about 10 s later: if it died before, the next owner took that write from the witness, after reads had not shown it. One conditional write in those tenures alone, ADR 0068's anchor. Taking the write up from the copy was rejected: it was answered with an error, and a copy is kept for up to an hour. Sealing the tenure at the witness first was rejected: the witness is dead, which is why the copy is used. While the bucket does not answer, such an actor answers `503` where it answered reads before, for the 8 s that the node's lease lasts without the bucket. Until that record is written the node remembers that it needs no witness, so a refused write leaves the actor no worse off. | [When the owner lives and the witness does not](../protocols/witnesses.md#when-the-owner-lives-and-the-witness-does-not) |
| 2027-01-01 | A tenure ends once its class is of another mode than `peer-held`. It kept its mode until it ended by itself, and that of a busy actor did not end: the operator had deployed a mode that the actor did not run. | `a_busy_peer_held_actor_runs_gated_soon_after_its_class_does` |

## Alternatives

- **Not building it.** The default if the threshold had not been met.
- **Two witnesses, a majority of three.** Survives any two losses of three, and is a
  consensus protocol in all but name. Too much for what a second copy is meant to buy.
- **A local fsync as the acknowledgement.** One machine's disk is no second copy.
- **Any peer, chosen for each write.** A takeover would have to ask every node, and could
  not tell silence from absence.

Rejected later:

- **A counter in the record** (`wasmkeep-owner 4`), so that a tenure may return to a store
  or write "no witness" twice. A change of format, for a tenure that outlives two
  witnesses.
- **A new generation at each change of witness.** That is a release and an acquisition:
  the actor stops and restores.
- **Waiting out a lost answer.** The promise would rest on how long a request can stay in
  flight. Sending the same write again does not.
- **Telling a dropped store to forget the tenure.** A late copy of that call could reach a
  store that is named again.
- **A later generation, or a snapshot, as proof for the sweep.** Both also follow an
  accepted loss or a restored archive, where the bucket never had the bytes.
- **Dropping the bytes after a time.** The age proves nothing. It only keeps the sweep off
  a live owner's path.
- **One write in 64 that waits for the bucket,** so that a snapshot can be taken. It would
  wait for the whole backlog, in the mode that was chosen for its latency.

## Consequences

- A durable write's latency no longer follows the bucket's tail while two nodes are
  healthy.
- One more thing can lose acknowledged data: two named nodes lost within one upload's
  delay.
- A takeover after an unclean stop has one more round trip, and a new way to wait.
- Each node keeps other nodes' unflushed bytes on its disk, bounded.
- Each tenure writes its ownership record once more.
