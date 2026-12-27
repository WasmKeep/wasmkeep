# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [`webhook.verify`](../apis-outside.md#receive-a-webhook) checks incoming
  webhooks in the host for actors and fronts in all six SDKs. It supports
  hex, timestamped and Standard Webhooks signatures. The shop uses it.

- A [guide to outside APIs](../apis-outside.md) and a [shop](../../examples/shop)
  with tests for a lost payment reply, retries and duplicate webhooks.

### Changed

### Fixed
