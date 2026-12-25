# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

### Fixed

- **After you put the directory and a shard of a sharded map back, `repair` shows the rows that it would leave
  behind before it does anything** (Rust and TypeScript). In 0.19.0 and 0.19.1 it could confirm the keeper
  first and show the list, or refuse, after that. It happened when another shard was in the middle of giving a
  range back, by a change that the map put back did not know. Whoever stopped there and lifted the hold had the
  older rows of that range served, and new writes went on top of them. The newer rows were not lost: their
  shard keeps them.

  **Only if you have repaired a map with 0.19.0 or 0.19.1 after putting its directory and a shard back:** build the
  app that calls `repair` with 0.19.2, hold the map, and run `repair` with the highest shard number. If it stops
  with a list, those rows are newer than what is served, or the serving shard lacks them. If you had accepted
  that list before, it does not stop again: then look in `check` for a line that names a shard for a range which
  the map gives another, mostly `aside N RANGE`. Such a line can also be a harmless, older leftover. To bring the
  rows back, export both shards (`wasmkeep actor export`) before you clear anything, and lift the hold. Write the
  rows that differ, or that the serving shard lacks, again through the map. Leave out the keys that your app has
  written or deleted since; nothing in the exports tells a deleted key from one that never arrived. Then clear the
  range as `advice` writes it out. A later `actor restore` of the serving shard to a moment before that loses those
  rows again.
