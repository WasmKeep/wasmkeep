# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A restore asked for before an actor deleted itself can no longer bring the deleted data
  back.** It took a `wasmkeep actor restore` that had to wait, a clean-up of the actor's old
  history held up by the bucket, and an actor that wrote again at once after its delete. In
  the same case the history of the actor's new life was deleted at once instead of after the
  retention window, so that no restore could go back to a moment in it.
- **An actor of a `peer-held` class could answer `503` for good after its node was
  lost.** It could happen once a node had held the actor for longer than the history
  retention, an hour by default. No write was lost, and an actor that is stuck answers
  again as soon as a node of this version takes it: there is nothing to do by hand.
  In every version since 0.13. While some nodes still run an older one, those go on
  refusing it
  ([ADR 0035](../adr/0035-a-recorded-head-on-hand-over.md)).
- **`wasmkeep cluster verify` says it of an actor that nodes would refuse.** It called
  such an actor whole.
