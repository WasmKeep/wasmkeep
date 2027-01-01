# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A write that was answered with an error could appear after a read had not shown it,**
  in `peer-held` classes. When an actor's second node was dead, its own node took the
  actor up again without a write that had failed, and served reads. If that node died
  within about 10 s, and the second node came back, the next node brought the failed write
  in. The actor's node now says in the ownership record, before the actor runs, that
  nothing more is to be taken from the second node. No confirmed write was lost. Since
  0.20.0; found in review.

- **An actor could stay down though its own node lived,** in `peer-held` classes. If
  the bucket stopped answering and the actor's second node died in the same moment,
  the actor answered `503` until that node was back, although the bucket had every
  write that was confirmed. The actor's node now takes it up again by itself once the bucket answers. No write was
  lost. Since 0.20.0; found by the
  [kill test of 0.32.0](../../bench/results/2027-01-01-v0.32.0-kill-test/gates.md).
