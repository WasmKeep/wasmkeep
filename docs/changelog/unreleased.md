# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A write could be called durable and be lost at a failover.** This concerns
  classes with strict writes, the default, in a cluster. It took three things: an
  event was cut (its time limit, or its node's lease ran out) in the moment its
  writes were read for the upload; later events, which still read those writes,
  changed nothing themselves, and one of them called `flush` and got `ok`; and the
  actor moved to another node, or restarted, before its next write. The writes of
  the event that was cut were then gone. Since 0.1.0 with `exec-durable`, since 0.5.0 with `flush`. A node now
  notices it at the end of the event that was cut and restores the actor from the
  bucket before anything else runs on it: the writes of that event are gone at
  once, and nobody was told that they are durable. Classes with batched writes
  and single nodes without a bucket were not concerned. Nothing to do but upgrade.
