# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- **Documentation.** [Automatic HTTPS](../deploy/https.md) is tested with Let's
  Encrypt itself, on three servers. The pages on
  [speed](../about/measurements.md) and the comparisons with
  [Cloudflare Workers](../about/compared-with-workers.md) and
  [celld](../about/compared-with-celld.md) have the figures of 0.32.0. The docs
  have a new look, with animations.

### Fixed

- **An actor could stay down though its own node lived,** in `peer-held` classes. If
  the bucket stopped answering and the actor's second node died in the same moment,
  the actor answered `503` until that node was back, although the bucket had every
  write that was confirmed. The actor's node now takes it up again by itself once the bucket answers. No write was
  lost. Since 0.20.0; found by the
  [kill test of 0.32.0](../../bench/results/2027-01-01-v0.32.0-kill-test/README.md#the-failure-an-actor-that-stayed-down).
