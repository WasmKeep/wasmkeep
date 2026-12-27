# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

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

### Changed

### Fixed
