# Unreleased

[All versions](../../CHANGELOG.md)

**Upgrade soon.** These faults were found by reading the code with one question for each
part that touches data: which order of events could lose something? Each needs a rare moment,
such as a node that dies, or an answer of the bucket that is lost, at one exact point. We know of
no case outside our tests.

### Fixed

#### For every app

- **An actor created again right after its last traces were removed keeps what it
  writes.** A day after an actor was deleted, a node removes its ownership record. If
  the bucket's answer to that last request was lost, or was a 5xx, the bucket client
  sent it again, and could erase the record of the same actor created anew in between:
  two nodes could then hold it, and writes already acknowledged were lost. Since
  0.15.0.
- **Deleting an actor's file can no longer erase a newer one of the same name.** If
  the bucket's answer to the delete was a 5xx, the bucket client sent it again for
  minutes, also once the actor had moved to another node. A file that the actor had
  written there since, under the same name, was erased. Since 0.6.0.
- **A write of an actor's file no longer goes over a newer one after the actor moved.**
  After a 5xx, the bucket client sent the write again for up to three minutes, also once
  another node had the actor, and could put the older content back. The write is now
  given up at the end of the node's lease, and answers `unavailable`. Since 0.6.0.
- **An alarm is not lost when a node dies while its actor deletes itself.** In a class
  with batched writes, the alarm's entry in the bucket was removed before the delete
  was recorded there. If the node died in between, or the bucket refused the delete, the
  actor stayed, with an alarm that never rang. The entry now goes after the delete.
  Since 0.5.0.
- **An actor is not deleted before its idle limit.** With `expire-after-idle`, the node
  compared its own clock with the bucket's time, which is in whole seconds. An actor
  used a moment before its limit ended could be deleted up to two seconds early. The
  limit is now never cut short. Since 0.5.0.
- **A deploy that lengthens or removes `expire-after-idle` counts at once.** A pass that
  was under way kept to the limit that it had begun with, and could still delete actors
  by it for as long as it took. The limit is now read again right before each delete.
  An actor kept for this is counted in `wasmkeep_expiry_kept_total` under `limit`.
  Since 0.5.0.

#### `wasmkeep actor restore` and `actor delete`

- An `actor restore` is no longer carried out twice, over newer writes, when the bucket
  did not answer the command's request and the node that carried it out stopped before
  it could say so.
- An `actor delete` is no longer carried out twice, on the actor created since, when the
  bucket did not answer the command's request and the node that carried it out stopped
  before it could say so.
- `actor restore` that ends as "refused" can no longer come into effect afterwards, when
  the node that had begun it was lost. The actor's head can move by one transaction with
  such an answer: an `--if-head` that you took before it then ends as a conflict, which
  names the head to ask again with.
- An `actor restore` that ended is no longer carried out by the next node, when the one
  that said "refused" or "conflict" stopped before it could delete the request. Nor does
  one come into effect later that the command had taken back after an error, once a node
  has looked at it.
- A node that stalled for longer than an `actor delete` or `actor restore` request may
  live no longer carries it out on what was written since.
- `actor delete` and `actor restore` send their request again if the bucket does not
  answer. They print the operation ID before they send it. If no answer comes at all, the
  error says that the request may have been filed, and how to ask with `--resume`.
- `actor restore` of a shard, a keeper or a directory of a held map is refused when the
  time of the deploy that holds it cannot be read: it went on without the 30 s that a
  call from before the hold may take.

**These fixes hold once every node of the app, and the command, run 0.18.6.** During the
upgrade a node of an older version can still carry a request out twice. Ask for no
`actor delete` or `actor restore` until it is done.

Three things about `wasmkeep actor restore` are not fixed in 0.18:

- **"Refused", or "absent", can be read of a restore that happens all the same,** if the
  node that said it lost the actor before its word reached the bucket, and another node
  carried the request out. After either, wait a minute and run the command again with
  `--resume <operation ID>`: it says "done" if the restore happened.
- **`--at` of an actor with `writes = "peer-held"` can miss a write from before that
  moment** that only its witness had yet: it is gone after the restore. Choose a moment
  that is some seconds old. If the actor's node was lost, ask the actor once first, so
  that its new node fetches those writes.
- **In rare cases its answer is wrong, or comes too early.** Ask for one restore of an
  actor at a time, and for the next only once the first has answered: one that ran can be
  told as "conflict" if a second followed at once. With `writes = "peer-held"`, "refused"
  can be said some moments before the bucket has what makes it final. If the command
  itself stood still for 50 minutes (a laptop that slept), stop it, and ask with
  `--resume <operation ID>` instead of letting it go on.

0.19 closes all three.

#### Backups

- **A backup made while a restore in place of the same app began could lack actors, and
  `backup verify` found nothing.** It is refused now. It took a restore that began within
  the few requests in which `backup create` looks at the app, and that ended while the
  backup was still copying. If a backup of yours ran beside such a restore, make a new
  one: the old one cannot be told by looking at it. **The fix is in the command that makes
  the backup:** a scheduled `backup create` stays exposed until the machine that runs it
  is upgraded, also when the nodes are.

#### Sharded maps (preview)

- **An `Admin::repair` of a sharded map that stops half way can no longer cost rows.** It ended a
  change at the target first, then at the source. If it stopped between the two, a source that had
  sent all its rows deleted them once the hold was lifted, also after a second `repair`, and also
  when `check` was clean. No shard served the target's copy, which could lack rows. It took a
  split or a merge that was running while its target, and then its source, were put back by
  `wasmkeep actor restore` to moments in the middle of it, which needs `--accept-lost-writes`. In
  every SDK since 0.17.0. `repair` now ends the source's side first, and ends such a change that an
  older one left.

  **What counts is the SDK of the app that calls `repair`:** build that app again. The shards'
  class can stay as it is.

  With an older one, look at `check` before you lift the hold, clean or not. If it says both
  `aside` for a shard and `change ... sealed` or `change ... closed` for another, keep the map held.
  Export both shards, put the keeper back to a moment before that change began, and run `repair` again. Then go
  on as [the guide](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check) says for `none` after an `aside`.
  Not for a map whose classes are built with the Rust SDK of 0.19: they lose no rows here, and their keeper, put
  back, waits for a `repair` of an SDK of 0.19.

#### Classes with `writes = "peer-held"`

- **`wasmkeep actor accept-loss` no longer relies on the clock of the machine that runs it.** On a
  machine whose clock was more than about 5 s fast, run right after `cluster fence`, it could free an
  actor whose old node still acknowledged writes for some seconds. It now watches that node's lease for
  15 s, once for each node.
- The guide says what to do with a node that was put back from an older copy of its disk, if a class has
  `writes = "peer-held"`: remove `witness/` from its data directory before you start it
  ([an actor that waits for its witness](../cluster-operations.md#an-actor-that-waits-for-its-witness)).
