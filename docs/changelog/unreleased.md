# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- Before upgrading the CLI, grant operators `s3:PutObject` with
  `If-None-Match: *` under `changes/TENANT/APP/` in the bucket prefix.
  Without this right the CLI refuses deploys, asset collection and changes
  to secrets. A deploy may finish its build before the refusal.
  Roles from 0.24 may lack this grant. In an emergency, pass
  [`--without-record`](../deploy/changes.md#emergency-rollback-or-change)
  to deploy, roll back or change secrets. This leaves no record.
  See the [policy example](../deploy/buckets.md#change-history).

### Added

- [`wasmkeep app changes`](../deploy/changes.md) lists these requests, the
  declared operator and the result. Use `--operator` or `WASMKEEP_OPERATOR`.
  Older commands leave gaps.

### Changed

### Fixed
