# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Operators can [limit each app](../deploy/several-apps.md) on a node.
  Set its request rate and burst, guest and SQLite CPU per event, and the
  number of SQLite calls at once. Metrics show limits, refusals and waits.

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

### Changed

### Fixed

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.
