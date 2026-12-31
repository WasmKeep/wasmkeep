# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- [`wasmkeep actor copies`](../delete-a-persons-data.md) shows what remains after an actor is deleted.
- [Try a change on a copy](../deploy/backup-and-restore.md#try-a-change-on-a-copy) with `backup restore --trial`. It skips sealed secrets and blocks outbound calls, alarms and schedules.

- **A node orders and renews its HTTPS certificates by itself.** Write `[certificates]` with `auto = true` and
  `terms-agreed = true` in the node file, and each hostname gets one of Let's Encrypt, or of another ACME authority. The
  certificate and its sealed private key are in the bucket: one node orders, any node answers the authority on port 80,
  and all serve it, after a restart at once. Turn it on once every node runs this version. Without a node file:
  `--auto-certificates NAME` ([HTTPS without a proxy](../deploy/https.md#automatic-certificates)).
- `wasmkeep cluster status` shows each hostname whose certificate the nodes order: when it ends, the last try, and why it
  failed. `wasmkeep certificate retry` ends the wait: they try again within a minute, or within an hour if you have a good
  certificate replaced. Two metrics and an alert,
  `WasmKeepCertificateNotOrdered`, tell of it too.
- **Drain a node or roll back a deploy from the local page.** `wasmkeep inspect --manage` shows what a change would do,
  and makes it once you type the name in your terminal ([the inspector](../inspector.md#make-changes-from-the-page)).
  Without `--manage` the page only reads, as before.
- **Headers and redirects for a site of files**, in `wasmkeep.toml`: a `Content-Security-Policy` for every page, or an old
  address that leads to the new one. And `/about` finds `about.html`, as SvelteKit and Next.js write it
  ([static assets](../static-assets.md#headers-and-redirects)). They need an app's upgrade floor at this version; deploy
  the files again after it. **For a single-page app:** once the upgrade is finalized and the files are deployed again,
  `/about` answers with `about.html` if there is such a file, where your app's `index.html` answered before. If `/about`
  is a route of the app, set `html-extension = false` under `[assets]`.

### Changed

- A node removes a database that nobody used there for seven days, once the bucket is proven to hold the same data ([unused local copies](../cluster.md#unused-local-copies)). `--local-copy-retention-secs` sets the time, or `never`. `wasmkeep_local_reclaimed_total` and `wasmkeep_local_reclaimed_bytes_total` have a `reason` label now, `removed` or `unused`.
- A deploy and a rollback say what changes of a site: how many files, redirects and headers, before they switch.
- In a `batched` class, a write is uploaded about two round trips after its event ended, even while a
  long event runs behind it. Before, it waited for that event to end.

### Fixed

- A slow disk or an unread log pipe could stop a node from answering requests
  or renewing its lease. The node now keeps serving. When lines did not fit in its queue, the log says how many;
  the metric `wasmkeep_log_lines_dropped_total` also counts those that could not be written.
- **Tests with the test kit that run side by side could mix up their nodes.** When two chose the same port, one test asked
  the other's node: it failed, with an answer such as "not found" for something just saved. Each kit now knows its own node.
- A write that failed because the disk was full or no memory was left, at one moment of its commit,
  could be uploaded as if it had succeeded, and the next write then never uploaded: after a restore the
  failed write was there and later ones were missing. Such a write is now left out.
