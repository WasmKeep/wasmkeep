# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- Nodes and commands [prefer fast bucket connections](../deploy/buckets.md#connection-choice)
  and close idle ones that stay slow. Busy lanes never hold up a request.
  Set `WASMKEEP_BUCKET_PREFER_FAST=0`
  to turn this off (#1153).

- Two metrics say what the pause after a node's death is made of:
  [`wasmkeep_takeover_seconds`](../monitoring.md) (how long after the actors were
  free they were fenced and taken) and `wasmkeep_restore_part_seconds` (the listing,
  the reads, what the witness held).

### Changed

- A dead node's actors are free **when its lease and the grace end**, about 15 s after
  its last heartbeat, and not at the next round of heartbeat reads, up to 3 s
  later. The other nodes look at that moment, with one read for each dead node, and
  not all at once.

- An actor with a **long history** is taken over sooner after its node died. The
  bucket lists 1,000 objects at a time, and a restore now asks for all parts of that
  listing at once: where the bucket is far away and answers requests side by side,
  10,000 objects take about the time of two requests and not of ten. Such
  an actor's history is now also read while its node is only suspected dead, which
  was left out for more than 4,096 objects. A restore of a long history makes one
  listing request more, and `wasmkeep_bucket_requests_total` counts each part.

### Fixed

- The guide for [three nodes behind one DNS name with Caddy](../deploy/front-door.md#dns-round-robin-with-caddy)
  said that each node gets a certificate of its own. That can fail, at the first one or weeks later at the
  renewal. It says now what the three need: one shared place, the DNS challenge, or a certificate you bring.
