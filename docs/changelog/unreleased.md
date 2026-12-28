# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

[Upgrading to 0.25](../deploy/upgrading-to-0.25.md) has the order and what to change.

- Before upgrading the CLI, grant `s3:PutObject` with `If-None-Match: *`
  under `changes/TENANT/APP/` in the bucket prefix. Check CI roles for
  `deploy`, `secrets set`, `secrets unset`, `secrets reset` and
  `secrets rotate-key`. Check timers that run `assets collect` or
  `state try-copy`. For drills, grant this right in the target bucket
  for `backup restore` and `actor restore`. Node commands and commands
  across apps such as `secrets rotate-key --all` use `changes/_cluster/`.
  See the [policy example](../deploy/buckets.md#change-history).
  Without the grant the CLI refuses [recorded changes](../deploy/changes.md#what-the-cli-records).
  A deploy may finish its build first. In an emergency, pass
  [`--allow-unrecorded`](../deploy/changes.md#emergency-rollback-or-change)
  to continue if the intent write fails.
  `backup create` and `backup prune` need no new rights or arguments.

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

- [`wasmkeep app changes`](../deploy/changes.md) lists recorded changes, the
  declared operator and the result. Use `--operator` or `WASMKEEP_OPERATOR`.
  For `secrets set`, `unset` and `reset`, the history shows how many
  entries you requested. It leaves out names, scopes and values.
  Older commands leave gaps.

- **Download links that point at a node take `Range` and `HEAD`**, as the bucket does
  on a presigned link: a player can seek and a download can be resumed on a node
  without a bucket too. `If-Range` takes the file's `ETag`, which these links now
  send. [How a link answers](../files.md#parts-of-a-file).

- `serve --max-open-downloads` (512 by default) bounds the downloads that are open
  at once through a node's links. Past it, a link answers 503 with `Retry-After`.
  `wasmkeep_blob_downloads_open` counts them.

- [`wasmkeep app files`](../files.md#what-files-an-app-has) counts an app's files
  in the bucket, their bytes, and the requests it takes to write each once more.

### Changed

### Fixed
