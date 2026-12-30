# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- A slow disk or an unread log pipe could stop a node from answering requests
  or renewing its lease. The node now keeps serving and reports how many log
  lines it left out when writing resumes.
