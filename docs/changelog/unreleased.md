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

- A **stop within 40 s after a start** was never complete, on a bucket that honours `If-Match`
  on a delete, so the next start waited about 15 s. A delete that the bucket refused counted as one
  that may still land, and each start of 0.21.0 and later sends one to find out what the bucket
  honours.

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.
