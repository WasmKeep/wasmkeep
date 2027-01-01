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

### Fixed

- **In `gated` classes, a large body written after `delete-self` could stand until the
  event's time limit.** It is refused at once when it has no room, as a body inside an
  open transaction is.
- **An actor could stay down though its own node lived,** in `peer-held` classes. If
  the bucket stopped answering and the actor's second node died in the same moment,
  the actor answered `503` until that node was back, although the bucket had every
  write that was confirmed. The actor's node now takes it up again by itself once the bucket answers. No write was
  lost. Since 0.20.0; found by the
  [kill test of 0.32.0](../../bench/results/2027-01-01-v0.32.0-kill-test/gates.md).
