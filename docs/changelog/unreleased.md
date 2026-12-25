# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **After you put the directory and a shard of a sharded map back, `repair` shows the rows that it would leave
  behind before it does anything** (Rust and TypeScript). In 0.19.0 and 0.19.1 it could confirm the keeper
  first and show the list, or refuse, after that. It happened when another shard was in the middle of giving a
  range back, by a change that the map put back did not know. Whoever stopped there and lifted the hold had the
  older rows of that range served, and new writes went on top of them. The newer rows were not lost: their
  shard keeps them.

  **Only if you have repaired a map with 0.19.0 or 0.19.1 after putting its directory and a shard back:** build the
  app that calls `repair` with 0.19.2, hold the map, and run `repair` with the highest shard number. If it stops
  with a list, those rows are newer than what is served, or the serving shard lacks them. Keys that are only
  missing there can also be ones that a client deleted while the split ran. If you had accepted that list before, it
  does not stop again: then look in `check` for a line that names a shard for a range which the map gives another,
  mostly `aside N RANGE`. Such a line can also be a harmless, older leftover, and it stays until the range is cleared.

  To bring the rows back, export both shards (`wasmkeep actor export`) before you clear anything, and lift the hold.
  The export is an SQLite file with all rows of the shard, those aside too: the rows are in `wasmkeep_shard_kv`, with
  the point of each key, and the ranges with their state in `wasmkeep_shard_ranges`. Write the rows of that range
  that differ, or that the serving shard lacks, again through the map. Leave out the keys that your app has written
  or deleted since; nothing in the exports tells a deleted key from one that never arrived. Then hold the map again
  and clear the range as `advice` writes it out. A later `actor restore` of the serving shard to a moment before that
  loses those rows again.
- **Rust: a file reader kept for a later event no longer tells the end of the file where it was
  only closed.** The host closes every reader of `blobs::open_read` when its event ends. Read on
  in the next request, message or alarm, it answered "end of file", so what was read until then
  looked like the whole file: a copy made of it could be finished, short, over a good one. It is
  an error now (`UnexpectedEof`). The file that was read is untouched, and a reader used within
  one event was never concerned. This is in the SDK since 0.6.0: build the app again with 0.19.2.
  If yours keeps a `blobs::Reader` in a `static`, a `thread_local!` or a struct that lives on,
  check the files it wrote from it, and open the file again in each event, from where the last
  one stopped (`open_read(key, Some((start, length)))`, while the ETag is the same).
