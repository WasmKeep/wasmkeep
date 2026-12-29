# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- [A Redis cluster binding](../connect-redis.md) no longer opens connections all the time after a burst of calls to one
  primary, when opening one takes longer than a call, as with TLS to a server some way off (#662). The calls to a primary
  now wait for the connection that is being opened to it. Where this went on, calls are several times as fast.
