# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A restore of the whole app right after `wasmkeep cluster forget` could be damaged by
  the forgotten node.** The command removed a stopped node's lease after 25 s. A restore
  waits for late requests of the app's nodes only as long as it finds their leases, and
  such a request can arrive for up to 40 s: a delete could take a file that the restore
  had just written, or a write that the backup did not have could come back. The command
  now refuses a lease younger than 41 s, and says how long to wait.
