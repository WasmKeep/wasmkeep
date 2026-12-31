# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **Four more example apps, in TypeScript:** a [booking
  page](../../examples/booking), a [contact form](../../examples/contact-form),
  a [live poll](../../examples/live-poll) and [short
  links](../../examples/short-links). Each has a page and tests.

### Changed

### Fixed

- **A request forwarded to a node that refused the connection could wait 30 s
  and then get `504`.** It happened, rarely, when the connection ended at the
  very moment the request was handed to it. The caller now gets `503` with
  `Retry-After` after about a second: the request was never sent, so it is safe
  to send again. Calls between actors and WebSocket upgrades are sent again by
  the node itself.
- **The test kit could not start an app with static files:** it stopped at a
  question that nobody could answer. It also never killed the node at a save of
  an actor whose name has a character other than `a-z`, `0-9`, `-`, `_` and
  `.`, such as `booking/room-1:2027-03-12`, and the test failed.
