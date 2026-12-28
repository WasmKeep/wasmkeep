# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Two metrics say what the pause after a node's death is made of:
  [`wasmkeep_takeover_seconds`](../monitoring.md) (how long after the actors were
  free they were fenced and taken) and `wasmkeep_restore_part_seconds` (the listing,
  the reads, what the witness held).

### Changed

- An actor with a **long history** is taken over sooner after its node died. The
  bucket lists 1,000 objects at a time, and a restore now asks for all parts of that
  listing at once: where the bucket is far away and answers requests side by side,
  10,000 objects take about the time of two requests and not of ten. Such
  an actor's history is now also read while its node is only suspected dead, which
  was left out for more than 4,096 objects. A restore of a long history makes one
  listing request more, and `wasmkeep_bucket_requests_total` counts each part.

### Fixed
