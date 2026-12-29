# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- Apps in one process share scheduled discovery, control reads and old
  lease listings. At rest the number of heartbeat reads now grows
  linearly with the number of apps.

### Fixed
