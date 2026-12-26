# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **`wasmkeep map check TENANT/APP` finds the sharded maps of an app and checks each,** with its bucket and nothing of your
  own to deploy: which maps there are, their highest shard numbers, and what the operator of each says and advises
  ([after a restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)). It needs a node of this
  version, and `map-operator.wasm` deployed with the app. It changes no map.
- **`wasmkeep map repair TENANT/APP` repairs the sharded maps of an app after a restore, in one command:** it holds them,
  waits until no node runs anything from before the hold, has the operator repair each, opens those that are clean, and
  checks them once more. It stops at rows that a map would leave behind, writes their list to a file, and goes on with
  `--accept FILE`. Without `--yes` it says what it would do. A map answers `503` while it is held
  ([how](../deploy/backup-and-restore.md#with-the-rust-classes-of-019)). Every node must run this version.
- **A version says which holds of sharded maps it lifted,** in its folder in the bucket (`lifted-holds`): for whoever looks
  later why a map was opened.

### Changed

- **A node's own `--env`, or a secret, no longer takes a deployed `WASMKEEP_SHARD_HOLD` away:** it can only hold more maps.
  One node without the hold served what the others did not, also in the middle of a repair. The new server is enough.
- **The operator of a map says what to add when `OPERATOR_CALLERS` leaves its caller out:** the name of the class, `_front`
  for the front, or `_command` for `wasmkeep map check` and `map repair`. It said `only actors of the app that may
  repair`. Deploy this version's `map-operator.wasm` for it.

### Fixed

- **A `repair` of a sharded map that cancels a change past its commit,** since the map was put back, first has the directory
  shut out a commit that was made again and is still on its way (Rust SDK). It could arrive after the target had dropped its
  copy, and nobody served the range then. Build the shards' class with this version.
- **A `repair` soon after the hold leaves no range of a sharded map without a server** (shards built with the Rust SDK
  of 0.20). A repair can have a shard cancel a change and serve its range again. If the call that makes the change in
  the map was still on its way, it arrived afterwards, and the map named a shard that does not serve the range. No row was lost,
  and it took a repair less than 31 s after the hold. The keeper now has the map refuse that change first; while the
  directory does not answer, the range stays closed.
  - **What to do:** build the shards' class, which is the keeper's too, with this version and deploy it (or this version's
    `sharded-kv.wasm`). A map where it has happened says `unnamed` and `aside` in `check`
    ([what to do then](../deploy/backup-and-restore.md#with-the-rust-classes-of-019)).
