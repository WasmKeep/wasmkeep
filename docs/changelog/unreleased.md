# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **A test kit: your app on a real node that dies at the write you choose,** in your own test runner, without Docker and
  without a bucket: `wasmkeep_sdk::test_kit` in Rust (feature `test-kit`), `@wasmkeep/sdk/test-kit`, `wasmkeep.test_kit`,
  `sdks/go/testkit`, `test_kit.zig` and `wasmkeep_test_kit.h`. `every_death` runs a test once for each write of the app,
  with the node killed before it is saved and after, and says which one your app does not bear
  ([guide](../build/testing.md)). It needs the `wasmkeep` command of the same version.

### Changed

### Fixed
