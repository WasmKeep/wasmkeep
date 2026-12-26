# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A key-value store gives no version of a key twice after a restore,** the store of one actor (`kv::Shard`) and a
  sharded map alike. **This concerns you only if you use `compare_and_set` or `delete_if`, or keep versions, across a
  `wasmkeep actor restore`** or a restore of the whole app. A store counts its versions itself, and one that was put back
  counted on from that moment: it could give a version that a client held already to another value. That client's
  `compare_and_set` then succeeded over a value that it had never seen. So it has been since the first release of each
  store. In a sharded map the same could happen after a `repair` that gave a range back to a shard which had given fewer
  versions than the other. Now a store that was put back goes past the clock, and the shard goes on from the other's
  number. **Versions of such a store jump once for each restore, to about 1,770,000,000,000,000,** and then count by one
  again; a store that nobody restores counts as before. What to do: rebuild the class of the store with
  the Rust SDK of 0.19.3; clients in any language stay as they are. After a restore that you made with an
  older version, have clients drop every version that they kept from before it, and read again. A store that was put
  back with the whole app (`wasmkeep backup restore`) before it had this version does not notice that: one
  `wasmkeep actor restore` of it, to now, closes the gap. Nothing tells whether it has happened to you. Not
  covered: a write with `durable: false`, which a node's death can lose together with its version, and the TypeScript SDK's
  own shard class.
