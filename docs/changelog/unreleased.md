# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **A test kit: your app on a real node that dies at the write you choose,** in your own test runner, without Docker and
  without a bucket: `wasmkeep_sdk::test_kit` in Rust (feature `test-kit`), `@wasmkeep/sdk/test-kit`, `wasmkeep.test_kit`,
  `sdks/go/testkit`, `test_kit.zig` and `wasmkeep_test_kit.h`. `every_death` runs a test once for each write of the app,
  with the node killed before it is saved and after, and says which one your app does not bear
  ([guide](../build/testing.md)). It needs the `wasmkeep` command of the same version.
- **A build that fails for want of a tool says so, and what to type.** `wasmkeep dev` and `wasmkeep deploy` name a tool
  that is not there or too old, `npm install` or a Python environment that was never made, and the WebAssembly target.
  `wasmkeep new` says it before the first build.
- **An install script for Linux,** `scripts/install.sh`: it takes a release's binary for this processor, checks it
  against the release's SHA-256 (and its signature, where cosign 3 is there), and puts it in place. With `--server` it
  also makes the user, the directories and the unit of [one node](../deploy/single-node.md): it shows each step, asks
  first, and starts nothing.

### Changed

### Fixed
