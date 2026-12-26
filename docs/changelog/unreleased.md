# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **A key-value store gives no version of a key twice after a restore,** the store of one actor (`kv::Shard`) and a
  sharded map alike. **This concerns you only if you use `compare_and_set` or `delete_if`, or keep versions, across a
  `wasmkeep actor restore`** or a restore of the whole app. A store counts its versions itself, and one that was put back
  counted on from that moment: it could give a version that a client held already to another value. That client's
  `compare_and_set` then succeeded over a value that it had never seen. So it has been since the first release of each
  store. In a sharded map the same could happen after a `repair` that gave a range back to a shard which had given fewer
  versions than the other. Now a store that was put back goes past the clock, and the shard goes on from the other's
  number. **Versions of such a store jump once for each restore, to about 1,770,000,000,000,000,** and then count by one
  again; a store that nobody restores counts as before. What to do: rebuild the class of the store with
  the Rust SDK of 0.19.3; clients in any language stay as they are. After a restore that you made with an
  older version, have clients drop every version that they kept from before it, and read again. A store that was put
  back with the whole app (`wasmkeep backup restore`) before it had this version does not notice that: one
  `wasmkeep actor restore` of it, to now, closes the gap. Nothing tells whether it has happened to you. Not
  covered: a write with `durable: false`, which a node's death can lose together with its version, and the TypeScript SDK's
  own shard class.
- **A queue gives no message id twice after a restore. Before, a message could be lost.** This concerns you if you put
  a queue back with `wasmkeep actor restore`, or an app with `wasmkeep backup restore --in-place`, while workers held
  messages, or if your consumers record the ids that they handled. A queue counts its ids itself, and one that was put
  back counted on from that moment. A new message could get the id of one that a worker had leased before the restore:
  that worker's `ack` then deleted the new message, which nobody had worked on, and its `retry` moved it. A consumer
  that drops the ids it has seen dropped the new message as a duplicate. So it has been since `actor restore` exists
  (0.5.0). Now a queue that was put back goes on from the clock. **Its ids jump once for each restore, to about
  1,770,000,000,000,000,** and then count by one again; a queue that nobody restores counts as before. What to do:
  rebuild the class of the queue with this SDK; clients in any language stay as they are. If you put a queue back with
  an older version: before the update, stop the workers and drop the ids that your consumers recorded since that
  moment. A queue that was put back with the whole app by an older version does not notice that: one `wasmkeep actor
  restore` of it, to now, closes the gap. Nothing tells whether it has happened to you.
- **An open page misses no message of a room that was put back.** This concerns you if you restore a broadcast room
  (`broadcast`, `RoomClient`) with `wasmkeep actor restore`, or with the whole app. A room gives each of its lives an
  epoch, and one that was put back gave an epoch again that open pages had positions in. Where the room had started
  anew between the restored moment and the restore, a page that had message 57 ignored the new 51 to 57, with no error.
  Nothing was lost in the room: a reload showed them. So it has been since rooms came (0.6.0), in Rust and TypeScript.
  Now the epoch after a restore is taken from the clock: pages take away what the room no longer has (`onLost`), and
  show what is written since. **Epochs of such a room jump to about 1,770,000,000,000,000,** which a browser reads
  exactly. What to do: rebuild the room's class with this SDK. Browsers, edges and pushers stay as they are.
- **An aggregation tree counts what is added to a leaf after a restore. Before, those adds were lost.** This concerns
  you if you use `aggregate` and put a leaf or a middle node back with `wasmkeep actor restore`, or the app with
  `wasmkeep backup restore --in-place`. A node numbers what it sends up. One that was put back used numbers again that
  its parent had already, and the parent skipped them as repeats, though the add had been answered `204`. That went on
  until the node had sent as many batches as before. So it has been since trees came (0.11), in Rust and TypeScript.
  Now such a node goes on from the clock. What to do: rebuild the class of the leaves and that of the nodes above them;
  they can be updated in any order, and the clients stay as they are. **Whether a leaf loses adds now:** compare
  `wasmkeep actor sql acme/shop leaf/TREE.0 "SELECT next_seq - 1 FROM wasmkeep_aggregate_meta"` with that leaf's `have`
  in `wasmkeep actor sql acme/shop sum/TREE "SELECT child, have FROM wasmkeep_aggregate_children"`. If the parent's is
  the higher one, it does. Once the leaf has caught up, only your own records show that a total is short. The lost adds do
  not come back; to mend a sum, add the difference to it (one `add`, which counts as one). After a restore, what a node had
  not sent at the restored moment, at most one flush, is counted twice. While the root still has an older SDK,
  its `batches_missed` shows a huge number after a restore; the totals are right.
