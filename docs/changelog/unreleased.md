# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

[Upgrading to 0.24](../deploy/upgrading-to-0.24.md) has the order and what to change.

- Rust `http::fetch` and `fetch_all` now return `http::FetchError` in
  place of `String`. Use `.into()` where you need a string. The `?`
  operator still works in functions returning a string error. Update
  explicit response literals for the new field. Rebuild C and Zig
  guests together with their SDK headers.

### Added

- [Live app usage](../monitoring.md#live-app-usage) on the metrics page.
  Each tenant and app has counters for outside requests, guest and SQLite
  time, resident actor-seconds, bucket operations and bytes transferred.
  The counters reset when the process restarts.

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

- **A node that comes back after a pause hears the others also where the app's upgrade record was put back.** In 0.23.1 it
  did so only while that record said that encrypting began. If both `state-keys/current` and the record were put back as
  they were before, it could write in the clear for a few seconds. Now a node lists all nodes once its lease is back, before
  it writes anything in the clear, and goes by what those that are live say. What stays is a node that comes back when no
  node is live that saw the app encrypted. At rest it costs nothing between two leases; after each such pause and at each
  start it costs one read more and a listing of the nodes, shared by the apps of a process. If that listing fails, the node
  acquires no actor and asks again.
  A node also says that it serves the app by its line only once it looked in its present lease: until then its heartbeat
  names no data keys. Another node that finds the app half encrypted no longer goes by the last word of one that ended.
  **All of this holds once every node runs 0.24.**
