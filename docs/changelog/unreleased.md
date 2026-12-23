# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **An edge of a big room on its way home, after a node restarted, is less often
  taken by another node.** Since 0.10.0, a node its clients reconnected through
  could take it if it had not read the home's heartbeat for a few seconds, or had
  wrongly judged the home failed. The edge then moved again, and its clients were
  closed again. It was rare
  ([#978](https://github.com/WasmKeep/wasmkeep/pull/978)).
