# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- Deploys, asset collection and changes to secrets now need permission to
  [create objects under `changes/`](../deploy/buckets.md#change-history).

### Added

- [`wasmkeep app changes`](../deploy/changes.md) lists these requests, the
  declared operator and the result. Use `--operator` or `WASMKEEP_OPERATOR`.
  Older commands leave gaps.

### Changed

### Fixed
