# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

### Changed

### Fixed
