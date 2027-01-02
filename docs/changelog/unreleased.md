# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **In `gated` classes, a caller that takes nothing of an answer for 30 seconds loses
  the rest.** The body breaks off. Before, that took one to two minutes. A slow caller
  that reads on keeps its answer.
- **In `gated` classes, the text of an error is cut after 3,840 bytes.** That is the
  text of an error that the guest answers, or of an event that failed.

### Added

- **Four metrics for the room that `gated` answers take:** `wasmkeep_gated_room_bytes`,
  `wasmkeep_gated_room_waits_total`, `wasmkeep_gated_room_wait_seconds` and
  `wasmkeep_gated_bodies_cut_total`. See
  [Gated writes](../reference/metrics.md#gated-writes).

### Changed

- **A node never holds more than 64 MiB of `gated` answers,** and for one actor never
  more than 4 MiB or 1,024 answers. What a connection is already writing to its
  caller is not in it, as in every class. A request now takes its room before it runs, and
  waits for it when the node is full. Before, these sizes only stopped the next event,
  so many actors with large answers could go far above them. Alarms and socket
  messages no longer wait for that room.
- **`wasmkeep_event_start_rule_wait_seconds` no longer counts the wait for that room.**
  Use `wasmkeep_gated_room_wait_seconds`.
- The CPU and time limits of SQL now also stop a statement in the middle of one long
  step. `DELETE FROM` and `DROP TABLE` of hundreds of megabytes, functions on JSON
  documents of several megabytes, full text indexes of long texts and full text queries of
  thousands of words used to finish past the limit; they now fail with `quota-exceeded`,
  and what they wrote is undone.
- A full text query (fts5) of many words takes far less time: 80,000 words took 4 s, and
  take about 0.1 s.

### Fixed

- **An outbound HTTP call keeps an answer that comes with the end of the connection.** A
  server may answer before it has read the whole request and hang up. Now and then the
  guest was then told `HttpProtocolError`, although the answer had arrived.
- **A write that was answered with an error could appear after a read had not shown it,**
  in `peer-held` classes. When an actor's second node was dead, its own node took the
  actor up again without a write that had failed, and served reads. If that node died
  within about 10 s, and the second node came back, the next node brought the failed write
  in. The actor's node now says in the ownership record, before the actor runs, that
  nothing more is to be taken from the second node. No confirmed write was lost. Since
  0.20.0; found in review.
- **Two requests got a plain `500` that said nothing of what had happened.** One whose actor
  wrote and returned without an answer now says `x-wasmkeep-outcome: unknown`: the write may
  be saved. One whose new actor could not send its first snapshot to the bucket now gets
  `503` with `Retry-After`: nothing ran, and the client can send it again.
- **In `gated` classes, a large body written after `delete-self` could stand until the
  event's time limit.** It is refused at once when it has no room, as a body inside an
  open transaction is.
- **An actor could stay down though its own node lived,** in `peer-held` classes. If
  the bucket stopped answering and the actor's second node died in the same moment,
  the actor answered `503` until that node was back, although the bucket had every
  write that was confirmed. The actor's node now takes it up again by itself once the
  bucket answers. No write was lost. Since 0.20.0; found by the
  [kill test of 0.32.0](../../bench/results/2027-01-01-v0.32.0-kill-test/gates.md).
