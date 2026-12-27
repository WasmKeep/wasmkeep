# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- Rust `http::fetch` and `fetch_all` now return `http::FetchError` in
  place of `String`. Use `.into()` where you need a string. The `?`
  operator still works in functions returning a string error. Update
  explicit response literals for the new field. Rebuild C and Zig
  guests together with their SDK headers.

### Added

- [Outgoing HTTP](../reference/api.md#outgoing-http) reports the failure
  kind and whether this attempt may have been sent. All six SDKs flag
  replies cut at the byte limit. The [shop](../../examples/shop) checks both.

- [`webhook.verify`](../apis-outside.md#receive-a-webhook) checks incoming
  webhooks in the host for actors and fronts in all six SDKs. It supports
  hex, timestamped and Standard Webhooks signatures. The shop uses it.

- A [guide to outside APIs](../apis-outside.md) and a [shop](../../examples/shop)
  with tests for a lost payment reply, retries and duplicate webhooks.

### Changed

### Fixed
