# Unreleased

[All versions](../../CHANGELOG.md)

**Act now if a class of a sharded key-value map has `expire-after-idle`:** first take
the limit off with a deploy, then upgrade. No format changes: move one node at a time,
from 0.18.2 or 0.17.6.

### Breaking changes

### Added

### Changed

### Fixed

- **An idle limit no longer deletes the parts of a sharded map.** If a class of a
  sharded map has `expire-after-idle`, **first take the limit off with a deploy**, off
  the shards' class and the directory's, **then upgrade**: an older node goes on
  deleting until every node is upgraded. Nobody else is concerned. Every version from
  0.12.0 to 0.18.2 deletes a shard, the keeper or the directory that nobody used for
  that long. A client then gets `404` for the shard's keys, the map takes new writes,
  and `check` can say `clean`. The history is erased at once, so only a backup brings
  the rows back
  ([has it happened, and the way back](../deploy/backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map),
  [#1021](https://github.com/WasmKeep/wasmkeep/pull/1021)).
- **`wasmkeep actor restore --from` finds an actor whatever its name.** Since 0.5.0
  it said `actor is not in backup run` for a name with a capital letter, a `:`, a
  space or another byte outside `a-z 0-9 _ - .`. The directory of every sharded map
  has such a name (`shard:MAP`). The backups hold these actors: run the command again
  with this version. `backup verify` and `backup restore` were never concerned
  ([#1023](https://github.com/WasmKeep/wasmkeep/pull/1023)).
- **`wasmkeep actor restore --from` puts back the directory and the keeper of a
  sharded map.** They were refused as too close to a split or a merge, from any
  backup: the command took the time of the actor's last write for the moment, and
  their last write is most often the split or the merge itself. The moment is now that
  of the backup, by the clock of the machine that made it: keep that clock right
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1024](https://github.com/WasmKeep/wasmkeep/pull/1024)).
- **`Admin::clear_aside` no longer deletes more rows than you say.** To drop a
  range that a `repair` set aside on a sharded map, you give the number of rows that
  `check` showed. Since 0.17.0 that number was ignored: if the range held more rows
  by the time of the call, for example after a restore of the shard, they were
  deleted too. Now the call is refused, deletes nothing, and says both numbers. This
  concerns you only if you drop such ranges, which only the Rust SDK can do. Rebuild
  the class that makes the call, and give the real number if it gave a made-up one
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1018](https://github.com/WasmKeep/wasmkeep/pull/1018)).
- **On macOS, the command that `wasmkeep feed` prints to close an open output
  works.** In 0.18.2 it was `chmod -R go= -- PATH`, which ends with an error on
  macOS. It is now `chmod -R -- go= PATH`, right on Linux too
  ([#1017](https://github.com/WasmKeep/wasmkeep/pull/1017)).
