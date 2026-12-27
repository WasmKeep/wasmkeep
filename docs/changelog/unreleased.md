# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A node could write in the clear into an app that is encrypted.** That took all of this at once: the app was being
  encrypted with `state seal`, of 0.22.0 or 0.23.0; a node of it stood still, or was cut off from the bucket, for longer than
  its lease (9 seconds) at that moment, and came back before the others had ended it (about 15 to 19 seconds); and in those
  seconds somebody put the older `state-keys/current` back into the bucket. No command of WasmKeep does the last. It lasted
  until the node looked again: as a rule some seconds, at the longest until its lease ended, the app's change marker moved,
  or it met an encrypted object. A node now hears the others anew before it goes on, while the app's upgrade record says that
  encrypting began, and writes nothing in the clear from the moment on at which one of them says that the app is
  encrypted. **That holds once every node runs 0.23.1.**
  **What stays:** a node that comes back after a pause can still write in the clear for a few seconds if, while it was
  away, the app was encrypted and then both `state-keys/current` and the app's upgrade record were put back as they were
  before, or if no other node of the app is running when it returns. Put nothing back under `formats/TENANT/APP/`.
  **To see whether it happened,** run `wasmkeep state status --history --secrets-key FILE` for the app. Before `--finish`,
  objects in the clear are nothing unusual, and the nodes encrypt them. After it, there must be none: nodes refuse one, and
  `wasmkeep cluster verify --deep` names the actor. An app that is not encrypted, or was encrypted while all its nodes ran,
  is not concerned.
