# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- **Long SQL of one app slows the other apps of its node less.** Once an event has
  used 5 ms of SQL CPU, it takes turns with the other long ones of its app, two at
  once for each processor. With many of them it can take longer, and the wait
  counts in the event's 30 s. An app also has a share of the node's threads for
  SQL, so one app no longer takes them all. With more than 24 busy apps on a node,
  an app can still wait for a thread
  ([limits](../reference/limitations.md#long-sql),
  [#995](https://github.com/WasmKeep/wasmkeep/pull/995)).

### Fixed

- **An actor could go on in its old mode of writes after a deploy changed it.** A
  busy actor of a class that was `peer-held` did so for as long as it was busy,
  and nothing said so. It now changes between two events, and its sockets close
  once. A class that goes from `batched` to `gated` runs no event without the new
  guarantee: while the earlier writes take too long to upload, callers get `503`
  with `Retry-After` ([when it
  changes](../build/what-saved-means.md#before-you-deploy-a-gated-class)).
- **Many deletes at once could wait for each other** in `gated` classes, when
  their answers filled the node's 64 MiB. Other `gated` actors of the node waited
  with them until callers gave up. An event that deletes its actor no longer waits
  for room.
- `wasmkeep dev` ran a `gated` class as `strict` after the first reload.
