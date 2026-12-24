# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- **After a restore of an app with a sharded map, run `check` again once the hold
  is gone** ([guide](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
  Only the guide changes ([#996](https://github.com/WasmKeep/wasmkeep/pull/996)).

### Fixed

- **On a bucket slower than 250 ms, a request that reaches another node than its
  actor's no longer waits twice,** and a new actor can again wake on a lighter
  node ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
- **A request kept for a takeover gets its `503` when its wait ends,** also while
  a slow bucket holds a read. Before, it could wait longer, or be sent on by a
  node that was stopping ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
- **A move no longer closes an actor's sockets for a node that may be dead:** it
  waits while the target's heartbeat has expired in the view of the node that
  holds the actor ([#993](https://github.com/WasmKeep/wasmkeep/pull/993)).
