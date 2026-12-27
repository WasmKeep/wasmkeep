# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- Rust `http::fetch` and `fetch_all` now return `http::FetchError` in
  place of `String`. Use `.into()` where you need a string. The `?`
  operator still works in functions returning a string error. Update
  explicit response literals for the new field. Rebuild C and Zig
  guests together with their SDK headers.

### Added

- [Stream an HTTP answer](../reference/api.md#stream-an-answer) in all six
  SDKs. Read bytes or complete server-sent events in groups of up to
  200 ms. A failed read reports the kind, whether the request may have
  left and how many bytes the host read.
- The [agent](../../examples/agent) streams each numbered attempt into a
  big room. It saves the final answer for readers who return later.

- Actors and fronts can use [an external S3 bucket](../connect-s3.md)
  in all six SDKs. The binding supports metadata, whole or ranged reads,
  writes, deletes, listings and signed links. Conditional writes and
  signed uploads each require a provider check and an explicit opt-in.

- [Workflows with named steps](../named-steps.md) have a Rust engine
  and [order handler](../../examples/order-steps) to build from source.

- [Workflows with named steps](../named-steps.md) use one engine,
  `workflow.wasm`. Write the handler in Rust, Python, Go, C or Zig.
  The engine saves each result and the next step with its alarm.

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
