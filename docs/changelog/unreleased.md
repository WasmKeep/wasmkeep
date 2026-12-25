# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A sharded map gives no version of a key twice after a restore** (shards built with the Rust SDK). A shard counts
  its versions itself, and one that `wasmkeep actor restore` put back counted on from that moment: it could give a version
  that a client already held to another value. That client's `compare_and_set` then succeeded over a value that it
  had never seen. The same after a `repair` which gave a range to a shard that had given fewer versions than the
  other. Now the first goes past the clock, and the second goes on from the other's number. **Versions of such a map
  jump, to about 1,770,000,000,000,000**; they grow as before, only not by one. Rebuild the shard class. Nothing
  tells whether it has happened to you: it takes a client that keeps a version across a restore and writes with it after.
