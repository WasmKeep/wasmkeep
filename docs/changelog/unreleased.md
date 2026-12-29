# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- The first wake of an actor after a quiet time is faster by up to three requests to the bucket. A node asks
  whether the app goes by its ownership records while it acquires the actor, no longer after that
  ([ADR 0068](../adr/0068-which-history-is-an-actors.md)).
- Apps in one process share scheduled discovery, control reads and old
  lease listings. At rest the number of heartbeat reads now grows
  linearly with the number of apps.

### Fixed
