# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **Python, Go, C and Zig are clients of a database kept by one actor,** as Rust and TypeScript are: `query`,
  `exec`, and several statements at once, all kept or none (`wasmkeep.db`, the package `sdks/go/db`, `wk_db_*`,
  `wk.db`; in C and Zig, add `wasmkeep_db.c` to the build). The errors and their texts are the same. The class that
  owns the tables stays in Rust or TypeScript
  ([the client](../database.md#python-go-c-and-zig), [#1092](https://github.com/WasmKeep/wasmkeep/issues/1092)).

### Changed

### Fixed
