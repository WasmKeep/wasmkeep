# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- **A release has 7 files, not 50:** `wasmkeep` for two kinds of machine, one archive `wasmkeep-components-<version>.tar.gz`,
  the C and Zig SDKs, `SHA256SUMS` and its signature. The components that were files of their own (`counter.wasm`,
  `kv.wasm`, `db.wasm` and the others) are in that archive, and [each guide](../kv-and-queues.md) says how to take one
  out. The SBOM is in the tarball of `wasmkeep`. `SHA256SUMS` is what is signed, so a script that fetched
  `<file>.sigstore.json` checks that one, then [the file against it](../deploy/single-node.md#1-install-the-binary).

### Fixed
