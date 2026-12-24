# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **If a class of an aggregation tree or of a large room has `expire-after-idle`,
  first take the limit off with a deploy, then upgrade:** an older node goes on
  deleting until every node is upgraded. Nobody else is concerned. The limit deleted
  their parts one by one, each once nobody had used it for that long. It no longer
  applies to them. Until now, of a tree since 0.11.0 and of a room since 0.6.0:
  - **An aggregation tree lost what was added.** Once a leaf had gone, every later add
    to it was answered as done and dropped, and the totals stood still. Once the root
    had gone, the totals began again at 0. What was dropped cannot be brought back.
  - **A large room could not be joined any more,** once its directory or an edge had
    gone, the directory even while people were connected. Once its pusher had gone,
    clients joined and heard nothing.

  In `wasmkeep_expiry_kept_total`, the directory of a sharded map now counts as
  `directory`, no longer as `sharded_map`
  ([what does not expire](../cluster-operations.md#idle-expiry)).
- **`wasmkeep feed compact` works on an app whose actors have names such as
  `bg:lobby`.** It failed with `Query returned no rows` on any name with a capital
  letter, a `:`, a space or another byte outside `a-z 0-9 _ - .`, as most directories
  have. After a poll that was interrupted at the wrong moment, every later poll ended
  with status 2 too, for such a name: the next poll puts that right by itself.
