# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

### Changed

### Fixed

- **After a restore, no number is given twice.** A key-value store counts its versions, a queue its message ids, a room
  its epochs, a leaf of an aggregation tree its batches. `wasmkeep actor restore` and `wasmkeep backup restore` put
  these counters back with the rows, and numbers that somebody held already were given again, to something else. **This
  concerns you only if you restore an actor or an app that uses one of the four.** What it cost is said for each below;
  a queue and a tree could lose data. So it has been since each of them can be restored (0.5.0), or since it exists
  (rooms 0.6.0, trees 0.11.0).
  - **Now** the counter goes past the clock once after each restore. Its numbers jump to about 1,798,000,000,000,000,
    which JavaScript reads exactly, and then go up by one again. Nothing changes for an actor that nobody restores.
  - **What to do:** rebuild the classes that hold them, with the Rust or TypeScript SDK of 0.19.3.
    Clients, consumers and browsers in any language stay as they are.
  - **Backups from before that:** if you restore the whole app from a backup that was taken before this SDK ran in an
    actor, that actor does not notice it, whichever version restores it. Restore the actor once more, by itself, to
    now: `wasmkeep actor restore CLASS/NAME --app APP --bucket BUCKET --at TIME`, with the present time.
  - Nothing tells whether it has happened to you before.
- **A key-value store gives no version of a key twice after a restore,** the store of one actor (`kv::Shard`) and a
  sharded map alike. Before, a `compare_and_set` or `delete_if` with a version from before the restore could succeed
  over a value that its client had never seen. In a sharded map the same could happen after a `repair` that gave a range
  back to a shard which had given fewer versions than the other; the shard now goes on from the other's number. After a
  restore that you made with an older version, have clients drop the versions that they kept, and read again. Not
  covered: a write with `durable: false`, which a node's death can lose together with its version, and the TypeScript
  SDK's own shard class.
- **A queue gives no message id twice after a restore. Before, a message could be lost:** the late `ack` of a worker that
  had leased a message before the restore deleted the new one with the same id, which nobody had worked on. And a
  consumer that records the ids it handled dropped the new message as a duplicate. If you put a queue back with an older
  version: before the update, stop its workers, and drop from what your consumers recorded the ids above the highest one
  that the queue had at the restored moment.
- **An open page misses no message of a room that was put back,** in Rust and TypeScript. Before, if the room had started
  anew between the restored moment and the restore, a page that had message 57 ignored the new 51 to 57, with no error.
  They were in the room, and a reload showed them. Now pages take away what the room no longer has (`onLost`), and show
  what is written since. Rebuild the room's class; edges and pushers can stay.
- **An aggregation tree counts what is added to a leaf after a restore,** in Rust and TypeScript. Before, a leaf or a
  middle node that was put back numbered its batches as others that its parent had, and the parent skipped them: adds
  that were answered `204` were lost, until the node had sent as many batches as before. Rebuild the classes of the
  leaves and of the nodes above them, in any order.
  - **Whether a leaf loses adds now:** compare
    `wasmkeep actor sql acme/shop leaf/TREE.0 "SELECT next_seq - 1 FROM wasmkeep_aggregate_meta"` with that leaf's `have`
    in `wasmkeep actor sql acme/shop sum/TREE "SELECT child, have FROM wasmkeep_aggregate_children"`. If the parent's is
    the higher one, it does. Once the leaf has caught up, only your own records show that a total is short.
  - **To mend a sum,** add the difference to it (one `add`, which counts as one), but only once the leaf's class is
    rebuilt and it has sent something since: before, the parent can skip that `add` too.
  - **Still not exact after a restore:** what a leaf had not sent at the restored moment, one flush at most, counts
    twice. Of a middle node, up to four batches of each child count twice, and what it had taken from its children since
    that moment and not yet sent up is lost.
  - While the root has an older SDK, its `batches_missed` shows a huge number after a restore. The totals are right.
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
- The files of a deleted actor that the delete itself could not remove (the
  bucket refused, or the node stopped), and uploads that landed late, stayed
  in the bucket for good in an app without the recorded-head format, and in
  any app when the ended actor had been removed before the last check. They
  are removed now. No live file was ever touched, and a delete that went well
  left nothing.
- The warning "a record nobody could judge for 25 hours" no longer comes
  about a day after an ordinary delete. A warning now means that files are
  still there, and names their folder;
  `wasmkeep_blob_sweeps_total{outcome="aged_out"}` counts the same.
