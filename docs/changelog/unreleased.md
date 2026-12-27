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
- **Live data in a page** (TypeScript, `@wasmkeep/sdk/browser`): `live("/rooms/lobby", load)` loads what a page shows
  again each time that something is published into a room, and `openRoom("/rooms/lobby")` gives the messages themselves,
  with `send`. In React they are the hooks `useLive` and `useRoom` (`@wasmkeep/sdk/react`). They come back after a lost
  connection, a dead node or a sleeping laptop, and miss nothing that the room still has
  ([guide](../build/react.md)).
- **A front serves a page's rooms with one call, in every language:** the join, the history and the publish that the page's
  client asks for, under one path. You say who asks and what they may do; pages of other sites are refused, but for those
  that you name (`origins`). `room::Rooms` in Rust, `room.serve` in TypeScript, Python and Zig, `room.Serve` in Go,
  `wk_rooms_serve` in C ([guide](../designing-for-hot-actors.md#the-fronts-half)).
- **`RoomClient.send`** sends into a big room from the page: in order, and once, also when an answer is lost. Give the client
  `publish`, your front's address for it. When it cannot tell whether a message was taken, it says so (`SendError`,
  `unknown`).

### Changed

- **The page's client of a big room, `RoomClient`, stops when its access ended,** and says so: `signed-out` after a second 401
  or 403 in a row (also for a join that was refused), `ended` after a close with 4403. Before, it tried for ever.
  `connect()` starts it again. **What to do:** let your front judge the history as it judges the join; and if you switch
  over the states in TypeScript, there are two more.
- A page that slept, or whose network was away, finds out at once whether its room connection still lives.
- `examples/ts-big-room` serves its room at `/rooms/lobby/join`, `history` and `publish`, with the ready handler and the
  ready client; the React guide builds a page that shows what others change while it is open.

### Fixed
