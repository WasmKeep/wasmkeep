# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

### Added

- **`wasmkeep actor accept-loss` says since when each actor waits,** and takes an
  actor beside `--node`: it is then given up alone, and only if it is that node that
  it waits for. If the node is live again with the writes, the command says not to
  give them up.
- **Two metrics for writes that only a witness holds:**
  `wasmkeep_witness_owed_total` and `wasmkeep_witness_owed_oldest_seconds`. Alert if
  the second stays above 600.

### Changed

### Fixed

- **A restore of the whole app right after `wasmkeep cluster forget` could be damaged by
  the forgotten node.** The command removed a stopped node's lease after 25 s. A restore
  waits for late requests of the app's nodes only as long as it finds their leases, and
  such a request can arrive for up to 40 s: a delete could take a file that the restore
  had just written, or a write that the backup did not have could come back. The command
  now refuses a lease younger than 41 s, and says how long to wait.
- **A node on a bucket that is slow to delete starts again at once after a clean stop.** A
  start waits for nothing if the stop before it was complete. A delete of old history
  that had no answer yet made nearly every stop count as not complete on such a bucket,
  and the next start waited up to 15 s. Those deletes no longer count, since nobody needs
  or writes such an object again. A stop, or a request for the actor, is not held up by
  one either.
- A node deletes old history, and the files of deleted actors, 20 objects at a time
  instead of 100 or 1,000. A bucket that is slow to delete no longer lets those requests
  run into the 30 s limit, after which they were sent again.
- **Acknowledged writes could stay on one node's disk for as long as nobody called
  the actor.** This concerns classes with `writes = "peer-held"`: their owner was
  killed, or all nodes were stopped while the bucket was slow and the stop logged
  `not complete`. Nothing was lost, but the loss of that one disk would have lost
  them. The node that holds such writes now brings them into the bucket by itself,
  about a minute after the owner is gone. On 0.19.0, call each actor once that
  `wasmkeep cluster verify` names as waiting.

**Sharded maps (preview).** The first three are about classes in TypeScript. They hold only when every shard of the map runs a
class built with this version: build and deploy it, and only then restore a part of the map.

- **A shard written in TypeScript no longer deletes rows because its change "has ended".** During a split or
  a merge, the source deletes its rows once the target serves them. It also took the answer that the change had
  ended for that. After a restore or a `repair` it can mean something else: the target's copy is aside, and rows can be
  missing in it. The source now keeps its rows, aside, and ends the change, as a Rust shard does. Since 0.16.0. We
  know of no way there without a restore.
- **A shard written in TypeScript takes no copy for whole once it has begun to delete it.** The copy kept its seal
  until the last batch. A `repair` that came between two batches could open it with rows missing. It now loses the seal
  with the first batch, takes no page, and is copied again, as in Rust. Since 0.16.0.
- **A split or a merge of shards written in TypeScript notices a target that was put back by one page.** If the answer to
  an earlier page had been lost, it did not, and an acknowledged write could be missing in the copy when the source
  deleted its own rows ([#920](https://github.com/WasmKeep/wasmkeep/issues/920), fixed for Rust in 0.19.0).
- **`Admin::cancel` of a split or a merge answers only once the bucket has it.** It could say `cancelling` while
  the upload was still on its way. If the shard's node died then, the change went on. It is an error now: read
  `status`, and call it again if the change still runs. In the Rust and the TypeScript shards, since 0.12.0.
- **`Admin::repair` raises the keeper's counters also when `check` is clean.** It left them out if there was nothing
  else to do. A keeper of an SDK before 0.19, or in TypeScript, that had been put back could then give the number of
  a change or of a shard a second time. A Rust keeper of 0.19 is not concerned: it asks for a repair after every
  restore. In every SDK that has `repair`.
- **`repair` in Go, Python, C and Zig no longer leaves newer rows behind without a word.** The Rust and the TypeScript
  SDK compare the rows first, and stop with a list. The other four set them aside, and could end clean. They refuse now,
  before their first step, if a shard has rows in a range that the map gives to another, and name the two SDKs whose
  `Admin` compares them.
