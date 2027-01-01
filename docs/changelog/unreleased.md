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
  and nothing said so. It now changes between two events, and its sockets close,
  as for a move. A class that goes from `batched` to `gated` runs no event without
  the new guarantee: while the earlier writes take too long to upload, callers get
  `503` with `Retry-After` ([when it
  changes](../build/what-saved-means.md#before-you-deploy-a-gated-class)).
- **Many deletes at once could wait for each other** in `gated` classes, when
  their answers filled the node's 64 MiB. Other `gated` actors of the node waited
  with them until callers gave up. An event that deletes its actor no longer waits
  for room.
- **A `gated` actor could wait for good after a delete that failed** before it
  reached the bucket. The node now gives it up, and its next event starts it again.
- **Start functions of an older deploy could run on newer data.** A node that had
  not read a deploy yet refused the event, but only after the old component's
  start functions, which can write. It now refuses before them.
- An actor that deleted itself with `delete-self-durable` in a start function that
  then trapped could show its old data to the next event.
- `wasmkeep dev` ran a `gated` class as `strict` after the first reload.
- **`map repair` could lift a hold that you had set.** That happened when an
  earlier run was cut off, its hold was lifted, and you held the same map again.
  It now lifts only the hold that it set itself
  ([repair the map](../operate/backup-and-restore.md#repair-the-map)).
- **The database client said `refused` for an answer `200` that it could not
  read.** The statement may have run, so the error is now the one that says that
  the outcome is unknown: `Call`, in every SDK. A migration says that it is safe
  to send again ([errors](../connect/database.md#what-an-error-means)).
- `backup verify` without `--run` checked the undo run of a restore if that was
  the latest run. It now checks the latest backup, and names both.
- **A node that restarted while it ordered a certificate waited up to 15
  minutes.** It now goes on about a minute after the order began. If it restarts
  again and again, it waits 15 minutes as before.
- `backup restore --in-place --deploy backup` stopped half-way if the app had no
  deploy in the bucket, and the app stayed held until `--abort`. It now refuses
  before it changes anything, and says what to do.
