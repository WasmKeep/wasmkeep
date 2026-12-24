# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **`wasmkeep deploy --replace-lost-version` replaces a current version whose
  manifest, or a configuration, is gone from the bucket,** and keeps the app's
  actors and files. Before, every deploy and rollback was refused
  ([how](../cluster-deploying.md#when-the-current-version-is-lost),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).

### Changed

- **A rollback makes a copy of the previous version current, under a new version
  id.** It takes as long as that copy inside the bucket, and ends with
  `FROM -> TO (deploy N), as version V`. Change a script that expects `TO` as the
  current version
  ([details](../deploy/upgrading-to-0.19.md#a-rollback-ends-on-a-new-version-id),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **Long SQL of one app weighs less on the other apps of its node.** Past 5 ms of
  SQL CPU, an event goes on in turns with the app's other long ones. It can take
  longer when many run at once, and the wait counts in the event's wall time. The
  apps still share the processors, and many events that are each short take no
  turns ([how](../concepts.md#events), [#995](https://github.com/WasmKeep/wasmkeep/pull/995)).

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
- **An actor's start that fails no longer uses up the SQL budget of the next one.**
  The actor's database is kept between the two, and so was what the first had used
  ([#995](https://github.com/WasmKeep/wasmkeep/pull/995)).
