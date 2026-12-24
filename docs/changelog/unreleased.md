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
- **If you back up a single server with the script from our guide, your copies hold no
  data.** From 0.4.0 (2026-11-14) to 0.18.3, the snapshot script in
  [One server (VPS)](../deploy/single-node.md#4-back-up-the-data) looked in the
  folder `actors`. Databases are under `state` since 0.4.0, so it copied none, and at
  most said that `actors` does not exist. What such a backup holds is from before your
  upgrade to 0.4.0, or nothing. Take the script from the guide again, run it, and see
  that the `state` folder of your backup has your `.db` files. The new one fails if it
  finds no database. The databases themselves are not touched. Copies made in a bucket
  (`--bucket`, `wasmkeep backup`) are not concerned.
- **A node that starts removes the database that an `actor restore`, cut short by a
  crash, left in its data directory.** It is a copy of the actor's data, readable by
  the node's account only, and nothing removed it. The folder is
  `state/<tenant>/<app>/.deleting/`.
