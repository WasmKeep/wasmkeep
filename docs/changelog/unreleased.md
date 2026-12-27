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

- A node that was started from **an older copy of its disk** finds that out before
  its witness store answers (`peer-held` classes). The store is set aside, and
  actors whose last writes only the right disk has answer 503, where up to now
  they were served without those writes. `wasmkeep cluster status`, `diagnose --app`,
  `cluster verify` and the new metric `wasmkeep_witness_older_stores` say so, with
  an alert and [what to do](../cluster-operations.md#a-witness-with-an-older-disk).
  Not covered: writes of about the last 2 s before the node died, and copies made
  before its first start with this version.

- The [21 Prometheus alerts](../monitoring.md#alerts-worth-having) cover
  writes waiting for the bucket, stuck history sealing, denied state keys,
  low disk space, lost leases, a disk that is an older copy, missing peers,
  app refusals and full pools.
  Tests check firing, recovery and a rolling upgrade of three nodes.

- [`wasmkeep app usage`](../monitoring.md#saved-app-usage) reads saved
  counters for a UTC day or month from a bucket or local data directory.
  It reports gaps in the table, JSON and CSV. Nodes keep 13 months under
  `usage/`, separate from app backups and restores.

- [Live app usage](../monitoring.md#live-app-usage) on the metrics page.
  Each tenant and app has counters for outside requests, guest and SQLite
  time, resident actor-seconds, bucket operations and bytes transferred.
  The counters reset when the process restarts.

- [`wasmkeep app changes`](../deploy/changes.md) lists these requests, the
  declared operator and the result. Use `--operator` or `WASMKEEP_OPERATOR`.
  Older commands leave gaps.

### Changed

### Fixed
