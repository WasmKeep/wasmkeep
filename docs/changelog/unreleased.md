# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

- In an app whose **files are encrypted in the bucket**, a file that is written again gets another
  `etag` each time, also with the same content. [Files](../files.md) says what to compare instead.

### Changed

### Fixed

- A file that a guest was writing in parts when its node crashed stayed on that node's disk, if
  the app moved away and did not start there again. Any start on that data directory
  removes it now. While it is written, only the node's own user can read it.

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.
