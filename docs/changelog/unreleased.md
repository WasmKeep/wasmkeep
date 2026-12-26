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
- **Python, Go, C and Zig are clients of a database kept by one actor,** as Rust and TypeScript are: `query`,
  `exec`, and several statements at once, all kept or none (`wasmkeep.db`, the package `sdks/go/db`, `wk_db_*`,
  `wk.db`; in C and Zig, add `wasmkeep_db.c` to the build). The errors and their texts are the same. The class that
  owns the tables stays in Rust or TypeScript
  ([the client](../database.md#python-go-c-and-zig), [#1092](https://github.com/WasmKeep/wasmkeep/issues/1092)).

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
