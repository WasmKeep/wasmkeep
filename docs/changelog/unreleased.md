# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **`wasmkeep actor restore` needs every node of the app on 0.19,** stopped nodes
  included, and the restored actor answers `503` for about 31 s before it runs
  again: no call it sent before can still arrive then. Restore no single actor
  during the upgrade, with a 0.18 command either
  ([what to change](../deploy/upgrading-to-0.19.md#actor-restore),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **Names that start with `WASMKEEP_HOST_` are the host's.** `deploy --config`,
  `--requires`, `--env`, `--front-env`, `[dev] env` and `secrets set` refuse one: a
  node with one in such a file does not start. A value that a running app has under
  one is no longer read
  ([what to look for](../deploy/upgrading-to-0.19.md#names-that-start-with-wasmkeep_host_),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).

### Added

- **An actor can tell that it was restored:** `env.get("WASMKEEP_HOST_INCARNATION")`
  answers its [incarnation](../concepts.md#incarnations) in every event, from every
  SDK that reads the environment. It changes with each restore
  ([#940](https://github.com/WasmKeep/wasmkeep/issues/940),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **`wasmkeep deploy --replace-lost-version` replaces a current version whose
  manifest, or a configuration, is gone from the bucket,** and keeps the app's
  actors and files. Before, every deploy and rollback was refused
  ([how](../cluster-deploying.md#when-the-current-version-is-lost),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`cluster verify`, `backup create` and `backup verify` read an app whose
  state is encrypted in the bucket**, with `--secrets-key`. No release encrypts
  it yet
  ([backups](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#957](https://github.com/WasmKeep/wasmkeep/pull/957)).
- **`backup restore` and `actor restore` take such an app too,** with
  `--secrets-key`, and `--from-secrets-key` where the backup has another. It comes
  back encrypted. A backup of one carries its data keys, wrapped, and needs the
  secrets key alone. It is backup format 3, which a `wasmkeep` before 0.19 refuses;
  every other backup is written as before
  ([restoring one](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#986](https://github.com/WasmKeep/wasmkeep/pull/986)).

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
- **`backup restore` and `actor restore` need GET and LIST on
  `formats/<tenant>/<app>/state-keys/` in the bucket they write to**, for any app.
  Where that is denied they are refused, since they could write in the clear into
  an encrypted app
  ([#986](https://github.com/WasmKeep/wasmkeep/pull/986)).
- **`wasmkeep actor restore` refuses to put one shard of a sharded map back to
  before a split or a merge that moved its rows.** It would serve the rows of that
  moment instead of the newer ones, and `check` is clean over them. The command
  offers the first good moment after the last such change. It refuses too where it
  cannot tell whether such a change ran: before, it only warned. To go back further,
  restore the whole map or the app. `--accept-old-rows` restores all the same;
  `--accept-lost-writes` does not cover it: change a script that relies on that. On a
  map with automatic splits, the refused requests fill the keeper's list, which has
  256 places: a restore to an older moment will often need `--accept-old-rows`
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1008](https://github.com/WasmKeep/wasmkeep/pull/1008)).

### Fixed

- **`check` on a sharded map could say clean while a shard served old rows.** Since
  0.17.0, when it learnt to say `stale` (before, it said nothing of this at all). It
  takes a merge that has done everything but its last step, and its target put back to
  before the merge. The shard then serves the rows of that time, and the newer ones are
  only in its history. `check` now says `stale` or `lost`, with what to put back. With
  the keeper put back too, `repair` waited for ever and asked to keep the map held: it
  now refuses, and says why.
  - **Who is concerned:** apps with a sharded key-value map that had a split or merge
    under way when one of its shards was restored. Nobody else.
  - **The fix is in the SDKs** (Rust, TypeScript, Go, Python, C and Zig), not in the
    nodes. Build and deploy, with the new SDK, the app that calls `check` and
    `repair`, and the app of the map's keeper if you use automatic splits: an old
    keeper does not see it, and can copy the old rows onward. A new SDK in the shards
    alone changes nothing.
  - **If you restored a shard in the past,** run the new `check`. It sees old rows only
    while that change still has a step to do. Once it has ended nothing can tell, and a
    clean `check` proves nothing: compare with an export from before the restore.
  - **Do not put one shard back to before the last split or merge that moved its rows**
    ([the guide](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
    [#1002](https://github.com/WasmKeep/wasmkeep/pull/1002)).

- **With `--secrets-key`, the files of `wasmkeep feed` that hold an actor's data
  are private whatever the directory's default rights.** In 0.18.0 and 0.18.1
  they could come out readable by other accounts of the machine, against what the
  docs said. **Look at the ones you have, once:** the next poll with the key names
  an `--out` or `--state` that is open and gives the command that closes it. It
  changes no rights itself
  ([the feed's output](../change-feed.md),
  [#1001](https://github.com/WasmKeep/wasmkeep/pull/1001)).
- **`wasmkeep backup create --cache` creates its directory for your account
  alone.** Its files already were
  ([#1001](https://github.com/WasmKeep/wasmkeep/pull/1001)).
- **`wasmkeep actor restore` of a shard offers the moment after a split or a
  merge also if the shard's node stopped just as it ended.** Since 0.18.0 it then
  offered only the moment before, and refused the one after as too close to a
  split ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1007](https://github.com/WasmKeep/wasmkeep/pull/1007)).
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
- **A client that opens a WebSocket just as its actor moves to another node, or as
  its node drains or loses its lease, is told to try again** (`503` with
  `Retry-After`). Before, its socket could open and close at once with 1008,
  `unavailable`, which some client libraries take as final
  ([#1000](https://github.com/WasmKeep/wasmkeep/pull/1000)).
- **A channel is always reported closed with the code its actor gave.** Rarely, on
  a loaded node, a client got 1006 and no reason instead, for example for a grant
  that was revoked (4403) ([#1003](https://github.com/WasmKeep/wasmkeep/pull/1003)).
- **A move no longer closes an actor's sockets for a node that may be dead:** it
  waits while the target's heartbeat has expired in the view of the node that
  holds the actor ([#993](https://github.com/WasmKeep/wasmkeep/pull/993)).
