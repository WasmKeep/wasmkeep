# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **`wasmkeep map check TENANT/APP` finds the sharded maps of an app and checks each,** with its bucket and nothing of your
  own to deploy: which maps there are, their highest shard numbers, and what the operator of each says and advises
  ([after a restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)). It needs a node of this
  version, and `map-operator.wasm` deployed with the app. It changes no map.

### Changed

### Fixed
