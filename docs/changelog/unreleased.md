# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **An answer to a read could be taken back** when an actor changed nodes twice within seconds, during a stall of the network
  or the bucket: an upload of an earlier owner landed after the answer and took the place of what was read. No confirmed
  write was lost. A node now uploads one small row before the first event if what it restored was not left by the owner just
  before it. That is one PUT more at about every second cold start of an actor that is only read
  ([#1169](https://github.com/WasmKeep/wasmkeep/issues/1169)).

- **`state seal --finish` or `state rotate-key --finish` beside a `backup restore`** of the same app could both end well,
  and leave actors that no node opens: the restore had brought objects in the clear, or under an older data key, which the
  app takes no more. A `--finish` now refuses while a restore is at work or was cut off, and a restore waits for a
  `--finish`, for about a minute at most ([details](../deploy/encrypting-an-app.md#a-restore-at-the-same-time)).

- **A restore of one actor could land in another app.** If the app was deleted and created again within the 50 minutes that
  a request lives, the old actor replaced the new one of the same name. Such a request is refused now, and so is one that
  passes 50 minutes during the last checks. `actor restore` also looks at the app and its nodes again right before it asks.
  Beside a node before 0.26.1 it can only warn.

- **`backup restore` on a machine whose clock is ahead** took a node that was running for a stopped one, and replaced the
  app under it. It goes by the bucket's clock now, also after the machine slept.

- **A node opens by one rule, at its start and after a lapse of its lease:** under the lease it has now, on the newest
  deploy it knows of, with that deploy's secrets. Before, it could serve for up to 3 s under an older deploy, which
  `wasmkeep map repair` counts on not happening, and a first event could miss a secret that was set just before. A bucket
  that says nothing of the current deploy holds a start back for 2 s at most.

- **`secrets set`, `unset`, `reset` and `rotate-key`:** when the bucket does not answer the write that makes a change
  current, the command reads it back instead of making the change a second time on top of another command's. Where it
  cannot tell, it says so and names both sequences. It sends nothing into an app that was created again meanwhile.

- A `backup restore` during which a rotation of the data key ended can be run again: it replaces its own copies under the
  older key.

- `backup restore --resume` with the ID of a restore that was undone no longer says that it is done. The undo has an ID of
  its own.
