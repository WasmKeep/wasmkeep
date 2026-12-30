# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

- An app may go from 0.19 or any later version to this one in one step, with every node stopped. Before, each minor
  version in between had to be installed and finalized. A node now starts over such an older upgrade floor once every
  node of another version has stopped cleanly or was fenced, whether or not the last upgrade was finalized. It raises the
  floor to the version before its own, so an older node than that does not come back. A rolling upgrade stays one minor version at a time
  ([Upgrading WasmKeep](../cluster-upgrades.md#with-every-node-stopped)).
- The first wake of an actor after a quiet time is faster by up to three requests to the bucket. A node asks
  whether the app goes by its ownership records while it acquires the actor, no longer after that
  ([ADR 0068](../adr/0068-which-history-is-an-actors.md)).
- Apps in one process share scheduled discovery, control reads and old
  lease listings. At rest the number of heartbeat reads now grows
  linearly with the number of apps.

### Fixed

- The first deploy of a new app may bring a class with `writes = "peer-held"`. It was refused with the advice to run
  `wasmkeep app format --enable`, though a new app records heads from the start. So were `deploy --recreate`, which also
  removed the app's tombstone before it refused, and a `backup restore` of such an app into a new place.
- `wasmkeep app format --enable` no longer waits for a moment at which nobody asks for an actor. One that was written
  several times a second could keep its node from following for minutes, or for good. The command now says which nodes it
  waits for, and a node names in its log an actor that takes longer than 10 s.
- An event that reached a node just as it lost the actor could be answered with "the history is incomplete" (500), as if
  the actor were damaged, when another node had taken it and collected old parts of its history. It is now told to try
  again.
- A release that waited while its node's lease ran out, and was sent once the lease was back, could say in the actor's
  ownership record that this node took the actor's history as it was, though it had run nothing of it. It now leaves what
  the record said. No loss of data by this is known.
- After a node died, a `GET` or a WebSocket upgrade that another node kept for one of its actors could wait up to 3 s
  longer than needed: when two nodes fenced the dead one in the same moment, the second took its refused write for a sign
  of life. And a fence that got no answer from the bucket was tried again 6 to 9 s later; it is now tried again at the
  next round of reads ([Node leases](../protocols/leases.md#by-a-peer)).
