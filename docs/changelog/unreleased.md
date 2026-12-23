# Unreleased

[All versions](../../CHANGELOG.md)

**Upgrade soon if your actors write with `RETURNING`, or group writes with
`SAVEPOINT`.** In every version so far, a write that answered an error could be
there all the same, and a part of a transaction could be lost while the rest was
kept. No format changes: move one node at a time, from 0.18.0 or 0.17.6.

### Breaking changes

### Added

### Changed

- **A `repair` of a sharded map that stops before its end now says to keep the
  map held.** Between two of its steps, two shards can serve one range. The hold
  hides it: lifted there, both take writes for the same keys, in 0.17 and 0.18.0
  too. Only the text changes, in every SDK and in the
  [guide](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)
  ([#940](https://github.com/WasmKeep/wasmkeep/issues/940),
  [#983](https://github.com/WasmKeep/wasmkeep/pull/983)).

### Fixed

- **A write with `RETURNING` could answer an error and still be written,** in
  every version since 0.1.0: `exec` of one that returned a row (`statement
  returns rows; use query instead of exec`), and `query` of one whose rows
  passed the 16 MiB result budget (`quota-exceeded`). An actor that then tried
  again may have written twice. Both now write nothing; inside your own
  transaction, that statement alone is undone and the transaction stays open
  ([#969](https://github.com/WasmKeep/wasmkeep/pull/969)).
- **Part of a transaction opened with `SAVEPOINT` could be lost while the rest was
  kept,** in every version since 0.1.0. If its last `RELEASE` answered an error
  (the database was full, or the statement reached its time limit), everything
  written since the `SAVEPOINT` was undone. But an actor that went on in the same
  event could still write and `COMMIT`: that succeeded, and kept only what came
  after the error. Now every later statement of that event is refused, and nothing
  of the transaction is kept, as after a failed `COMMIT`. Actors that use `BEGIN`
  and `COMMIT`, or that stop at the error, were not affected
  ([#979](https://github.com/WasmKeep/wasmkeep/pull/979)).
- **A statement stopped at its time or CPU budget just as it committed** could
  answer `quota-exceeded` with its writes made. It now answers that it
  succeeded ([#969](https://github.com/WasmKeep/wasmkeep/pull/969)).
- **SQL's `unhex` with two arguments, and a `SELECT` that calls `optimize`** (fts3
  and fts4), now stop at the limits of other statements
  ([#969](https://github.com/WasmKeep/wasmkeep/pull/969)).
- **After a node restarts, a big room's clients are less often disconnected more
  than once.** Rarely, since 0.10.0, another node took an edge on its way home,
  which then moved again ([#978](https://github.com/WasmKeep/wasmkeep/pull/978)).
- **A witness store no longer keeps bytes for good.** For a `peer-held` class, a
  node could keep another node's landed writes for ever, up to its 256 MiB:
  always for a name with a capital, `:`, `@`, a space or an accent. They now go
  once the actor's ownership record shows that nobody can ask for them, or the
  actor was removed. `wasmkeep_witness_sweeps_total` has three new outcomes,
  `over`, `loss_accepted` and `removed`: add them where you count drops
  ([#622](https://github.com/WasmKeep/wasmkeep/issues/622),
  [#972](https://github.com/WasmKeep/wasmkeep/pull/972)).
- **One stale read of an ownership record no longer gives an actor two owners,**
  nor makes a node forget what it acknowledged. It takes a bucket that returns
  stale reads, which is not supported: `wasmkeep cluster diagnose` checks yours
  ([#800](https://github.com/WasmKeep/wasmkeep/issues/800),
  [#976](https://github.com/WasmKeep/wasmkeep/pull/976)).
- **An ownership record no longer says less than was acknowledged** after an
  acquisition that got no answer. It mattered only if the bucket's listing was
  behind too ([#981](https://github.com/WasmKeep/wasmkeep/pull/981)).
- **Idle actors expire on a very slow bucket too.** Since 0.15.0, none did while
  a pass's listings took longer than its ten minutes. The node now logs such a
  pass ([#974](https://github.com/WasmKeep/wasmkeep/pull/974)).
- **An idle actor's history that takes over 5 seconds to list is compacted.**
  Since 0.8.0, its old objects stayed in the bucket
  ([#974](https://github.com/WasmKeep/wasmkeep/pull/974)).
- **`wasmkeep assets collect` checks the app's upgrade floor and its live nodes'
  versions,** as `wasmkeep deploy` does, and deletes nothing if this `wasmkeep`
  is too old or too new for them
  ([#980](https://github.com/WasmKeep/wasmkeep/pull/980)).
