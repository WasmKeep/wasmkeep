# Unreleased

[All versions](../../CHANGELOG.md)

**Upgrade soon if you restored a shard of a sharded key-value map, or if you run
`wasmkeep feed` with `--secrets-key`.** The first fix is in the SDKs: build and
deploy your app again with the new one. No format changes: move one node at a
time, from 0.18.1 or 0.17.6.

### Breaking changes

### Added

### Changed

- **Fewer bucket reads for a busy actor behind a load balancer, and fewer `503`s
  right after it moves:** a request with no body, or a call, that the former
  owner refuses goes on to the new one
  ([#988](https://github.com/WasmKeep/wasmkeep/pull/988)).
- **After a restore of an app with a sharded map, run `check` again once the hold
  is gone** ([guide](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
  Only the guide changes ([#996](https://github.com/WasmKeep/wasmkeep/pull/996)).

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
- **On a bucket slower than 250 ms, a request that reaches another node than its
  actor's no longer waits twice,** and a new actor can again wake on a lighter
  node ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
- **A request kept for a takeover gets its `503` when its wait ends,** also while
  a slow bucket holds a read. Before, it could wait longer, or be sent on by a
  node that was stopping ([#987](https://github.com/WasmKeep/wasmkeep/pull/987)).
