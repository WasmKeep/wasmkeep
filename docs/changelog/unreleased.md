# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A restore asked for before an actor deleted itself can no longer bring the deleted data
  back.** It took a `wasmkeep actor restore` that had to wait, a clean-up of the actor's old
  history held up by the bucket, and an actor that wrote again at once after its delete. In
  the same case the history of the actor's new life was deleted at once instead of after the
  retention window, so that no restore could go back to a moment in it.
