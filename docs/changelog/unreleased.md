# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **Two requests got a plain `500` that said nothing of what had happened.** One whose actor
  wrote and returned without an answer now says `x-wasmkeep-outcome: unknown`: the write may
  be saved. One whose new actor could not send its first snapshot to the bucket now gets
  `503` with `Retry-After`: nothing ran, and the client can send it again.

- **An actor could stay down though its own node lived,** in `peer-held` classes. If
  the bucket stopped answering and the actor's second node died in the same moment,
  the actor answered `503` until that node was back, although the bucket had every
  write that was confirmed. The actor's node now takes it up again by itself once the bucket answers. No write was
  lost. Since 0.20.0; found by the
  [kill test of 0.32.0](../../bench/results/2027-01-01-v0.32.0-kill-test/gates.md).
