# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A restore of the whole app right after `wasmkeep cluster forget` could be damaged by
  the forgotten node.** The command removed a stopped node's lease after 25 s. A restore
  waits for late requests of the app's nodes only as long as it finds their leases, and
  such a request can arrive for up to 40 s: a delete could take a file that the restore
  had just written, or a write that the backup did not have could come back. The command
  now refuses a lease younger than 41 s, and says how long to wait.
- **A node on a bucket that is slow to delete starts again at once after a clean stop.** A
  start waits for nothing if the stop before it was complete. A delete of old history
  that had no answer yet made nearly every stop count as not complete on such a bucket,
  and the next start waited up to 15 s. Those deletes no longer count, since nobody needs
  or writes such an object again. A stop, or a request for the actor, is not held up by
  one either.
- A node deletes old history, and the files of deleted actors, 20 objects at a time
  instead of 100 or 1,000. A bucket that is slow to delete no longer lets those requests
  run into the 30 s limit, after which they were sent again.
