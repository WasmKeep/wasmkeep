# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **`wasmkeep deploy --replace-lost-version` replaces a current version whose
  manifest, or a configuration, is gone from the bucket,** and keeps the app's
  actors and files. Before, every deploy and rollback was refused
  ([how](../cluster-deploying.md#when-the-current-version-is-lost),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`cluster verify`, `backup create` and `backup verify` read an app whose
  state is encrypted in the bucket**, with `--secrets-key`. No release encrypts
  it yet, and restores do not take such an app yet
  ([backups](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#957](https://github.com/WasmKeep/wasmkeep/pull/957)).

### Changed

- **Fewer bucket reads for a busy actor behind a load balancer, and fewer `503`s
  right after it moves:** a request with no body, or a call, that the former
  owner refuses goes on to the new one
  ([#988](https://github.com/WasmKeep/wasmkeep/pull/988)).
- **A rollback makes a copy of the previous version current, under a new version
  id.** It takes as long as that copy inside the bucket, and ends with
  `FROM -> TO (deploy N), as version V`. Change a script that expects `TO` as the
  current version
  ([details](../deploy/upgrading-to-0.19.md#a-rollback-ends-on-a-new-version-id),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`cluster verify` needs GET on `state/<tenant>/<app>/actors/` without
  `--deep` too**: it looks at the start of one history object of each app.
  Where that is denied, it ends with exit code 2
  ([verifying a bucket](../cluster-operations.md#verifying-a-bucket),
  [#957](https://github.com/WasmKeep/wasmkeep/pull/957)).

### Fixed

- **A late delete of an old version can no longer break the version an app runs.**
  `wasmkeep deploy` removes versions beyond the five kept. If one of its deletes
  landed after six rollbacks in a row, or after the app was deleted and created
  again, the current version could lose its component or its manifest. An older
  `wasmkeep` still has the problem for its own rollbacks and deploys
  ([#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **A rollback whose answer from the bucket was lost is no longer reported as
  failed.** Run again, it went two versions back
  ([#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **On a bucket slower than 250 ms, a request that reaches another node than its
  actor's no longer waits twice,** and a new actor can again wake on a lighter
  node ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
- **A request kept for a takeover gets its `503` when its wait ends,** also while
  a slow bucket holds a read. Before, it could wait longer, or be sent on by a
  node that was stopping ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
- **A move no longer closes an actor's sockets for a node that may be dead:** it
  waits while the target's heartbeat has expired in the view of the node that
  holds the actor ([#993](https://github.com/WasmKeep/wasmkeep/pull/993)).
