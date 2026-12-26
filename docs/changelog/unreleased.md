# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **An aggregation tree without writing its classes:** a release carries `tree.wasm`, for the leaves and the sums, beside
  `directory.wasm`. An app in any language names them in `wasmkeep.toml` and counts with its client
  ([guide](../designing-for-hot-actors.md#add-into-an-aggregation-tree)).

### Changed

- **TypeScript: `aggregate.define()` is deprecated** and goes in 0.22.
  - **What to do:** give the leaf and the sum class `tree.wasm`, both in one deploy, and put `flushEveryMs` into their
    configuration as `FLUSH_EVERY_MS`. The totals stay, and nothing is counted twice or lost on the way.

### Fixed
