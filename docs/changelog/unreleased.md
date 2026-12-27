# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [`wasmkeep app usage`](../monitoring.md#saved-app-usage) reads saved
  counters for a UTC day or month from a bucket or local data directory.
  It reports gaps in the table, JSON and CSV. Nodes keep 13 months under
  `usage/`, separate from app backups and restores.

- [Live app usage](../monitoring.md#live-app-usage) on the metrics page.
  Each tenant and app has counters for outside requests, guest and SQLite
  time, resident actor-seconds, bucket operations and bytes transferred.
  The counters reset when the process restarts.

### Changed

### Fixed
