# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **After a node restarts, a big room's clients are less often disconnected more
  than once.** Rarely, since 0.10.0, another node took an edge on its way home,
  which then moved again ([#978](https://github.com/WasmKeep/wasmkeep/pull/978)).
