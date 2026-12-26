# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A restart after a deploy compiles nothing again.** A node that took a new version over while it ran kept the compiled
  components in memory only, so its next start compiled them once more: seconds for one that carries a JavaScript
  or Python engine, for each app. They go into `--cache-dir` now, and a deploy compiles only the components that it changes.
