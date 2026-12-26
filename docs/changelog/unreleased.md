# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **A client of a big room can be disconnected at once** (#1119), when its access is taken away:
  `room::Client::disconnect` in Rust, `room.Client.disconnect` in TypeScript and Python, and the same in Go, C and Zig.
  It closes every connection that the client has to the room, with the code 4403, and says how many. Let your front
  refuse the client first ([guide](../designing-for-hot-actors.md#take-a-clients-access-away)).
  - **What to do to use it:** build the front with this version, and deploy this version's `big-room.wasm` (or your own
    classes, built with it) for the room, its pusher, its edges and its relays. While one of them is of an older version,
    the call is an error that names it, never "nobody was connected".

### Changed

### Fixed
