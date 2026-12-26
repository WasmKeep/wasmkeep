# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A `repair` soon after the hold leaves no range of a sharded map without a server** (shards built with the Rust SDK
  of 0.20). A repair can have a shard cancel a change and serve its range again. If the call that makes the change in
  the map was still on its way, it arrived afterwards, and the map named a shard that does not serve the range. No row was lost,
  and it took a repair less than 31 s after the hold. The keeper now has the map refuse that change first; while the
  directory does not answer, the range stays closed.
  - **What to do:** build the shards' class, which is the keeper's too, with this version and deploy it (or this version's
    `sharded-kv.wasm`). A map where it has happened says `unnamed` and `aside` in `check`
    ([what to do then](../deploy/backup-and-restore.md#with-the-rust-classes-of-019)).
