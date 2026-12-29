# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **The files of an app that is there already can be encrypted**, once its state is: `wasmkeep state seal --files`, in three
  steps, while the app is served ([how](../deploy/encrypting-an-app.md#the-files-of-an-app-that-is-there-already), #967). First its download links go through your nodes,
  which you can take back. An hour later each new file is encrypted, for good, and the nodes do those from before. The last step
  makes the nodes refuse a file in the clear. Every node, and every machine that makes backups, needs 0.27, and the app is finalized at it.
  Each file gets another `etag` and time once.
  The last step refuses while the bucket shows a node that went away without a clean end: end its process, then name it with `--node-has-ended`.

- [Dead letters page by page](../kv-and-queues.md#queues), from any place, and their deletion, in every SDK
  with a queue client (#480). The queue's class needs the new SDK too; an older one refuses the calls, and the error says so.
  A dead letter has a new field, `body_omitted`: its body did not fit in the call, and [must not be sent again](../kv-and-queues.md#queues) as the empty one that came.

### Changed

- **Before you finalize a cluster to 0.27, upgrade every machine that runs `wasmkeep` commands**, a backup host for one. From
  that floor on, an encrypted app's floor record [numbers its mark](../cluster-upgrades.md), so that a late request cannot take it off. A
  `wasmkeep backup` older than 0.27 does not read that, and completes no run. The plan of `cluster upgrade finalize` names those apps.

- A workflow instance says which SDK wrote its values. A class that moved between Rust and TypeScript now
  [refuses the other's instances](../languages.md#the-sdks-own-tables), and does not go on with wrong values. Instances from before go on as they are (#480).

- A queue, a key-value store and a workflow class answer a call that their SDK does not know with `501` and the
  class to build again. It was `404`, which a caller could take for a missing key or instance (#480).

- **A release has 7 files, not 50:** `wasmkeep` for two kinds of machine, one archive `wasmkeep-components-<version>.tar.gz`,
  the C and Zig SDKs, `SHA256SUMS` and its signature. The components that were files of their own (`counter.wasm`,
  `kv.wasm`, `db.wasm` and the others) are in that archive, and [each guide](../kv-and-queues.md) says how to take one
  out. The SBOM is in the tarball of `wasmkeep`. `SHA256SUMS` is what is signed, so a script that fetched
  `<file>.sigstore.json` checks that one, then [the file against it](../deploy/single-node.md#1-install-the-binary).

### Fixed
