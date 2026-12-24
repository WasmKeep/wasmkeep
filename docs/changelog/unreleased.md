# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **`Admin::clear_aside` no longer deletes more rows than you say.** To drop a
  range that a `repair` set aside on a sharded map, you give the number of rows that
  `check` showed. Since 0.17.0 that number was ignored: if the range held more rows
  by the time of the call, for example after a restore of the shard, they were
  deleted too. Now the call is refused, deletes nothing, and says both numbers. This
  concerns you only if you drop such ranges, which only the Rust SDK can do. Rebuild
  the class that makes the call, and give the real number if it gave a made-up one
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1018](https://github.com/WasmKeep/wasmkeep/pull/1018)).
