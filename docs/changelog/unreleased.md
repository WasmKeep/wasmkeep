# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A request forwarded to a node that refused the connection could wait 30 s
  and then get `504`.** It happened, rarely, when the connection ended at the
  very moment the request was handed to it. The caller now gets `503` with
  `Retry-After` after about a second: the request was never sent, so it is safe
  to send again. Calls between actors and WebSocket upgrades are sent again by
  the node itself.
