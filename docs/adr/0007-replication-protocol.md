# 0007. Replication protocol: chained segments and the acknowledgement rule

- Status: accepted (2026-11-02: the madsim replication case passes, and
  removing the acknowledgement rule is caught)
- Amended by [ADR 0020](0020-one-lease-per-node.md) (2026-11-07):
  ownership is a node lease plus an ownership record per actor; where this
  record says lease, read the actor's hold (`LeaseView`: the hold exists and
  the node lease is valid).
- Amended by [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (planned, 0.4.0): history keys move under the app's root, `state/<tenant>/<app>/`.
- Amended by [ADR 0034](0034-batched-plain-writes.md) (proposed 2026-11-15, accepted and shipped in 0.5.0): in a class with batched writes a segment carries the commits of several events, one segment is in flight per actor, and snapshots and resets are taken only at the acknowledged head with nothing in flight. The checkpoint sentence under Capture is corrected in place (2026-11-15).
- Amended 2026-12-24: a node reads the history of an actor it is asked for while its owner is only suspected dead; the restore lists and plans as before. See the amendment at the end.
- Date: 2026-11-02
- Milestone: [M2](../../ROADMAP.md#m2-cluster-and-durability)
- Amended by [ADR 0035](0035-a-recorded-head-on-hand-over.md) (2026-11-17, per app once enabled): a release records the acknowledged head in the ownership record, and a restore must prove it (the exact position on the selected chain, a later generation on it, or a listed floor the snapshot base links back to) before activation; a miss is listed again within a bound, then refused with 503. Strongly consistent listing remains the contract for crash recovery.
- Amended 2026-12-29: a hold tells nobody what it restored before that is the state for good. See the amendment at the end.

## Context

Leases (`wasmkeep_cluster::lease`) give each actor at most one owner at a time,
under the skew bound. Replication must turn that into the guarantee
WasmKeep promises: **a write acknowledged as durable is never lost, and a
stale owner can never corrupt what the next owner restores.**

Two facts make this harder than "upload files":

1. Ownership is time-based. An upload started while the lease was valid can
   complete after it expired, after another node took over and listed the
   bucket (a slow PUT that still succeeds).
2. A conditional create of a new key succeeds for a stale owner too. Key
   names alone do not fence.

## Decision

### Capture

Actor databases run in WAL mode with automatic checkpoints off. After each
event commits, the replicator reads the WAL frames appended since its last
position, keeps the last version of each page up to the last commit frame,
and encodes one LTX file (ADR 0005) for the next transaction id. Pre- and
post-apply checksums come from per-page checksums kept in memory.
*(Corrected 2026-11-15.)* The replicator checkpoints (`TRUNCATE`) after a
capture, before the upload, once the WAL file reaches 4 MiB (or the WAL
cap if lower) with no transaction open (`ActorDb::take_changes`), and
before a snapshot reads every page. This text said it waited until the
segment was uploaded; it never did. It is safe because a local file is
trusted again only when its sidecar names the chain's head and the
file's checksum is the sidecar's, so a file checkpointed ahead of the
bucket is downloaded again ([ADR 0034](0034-batched-plain-writes.md),
section 13).

### Keys: every segment names its parent

```text
actors/<tenant>/<class>/<name>/
  wal/<txid:016x>-<generation:016x>-<parent generation:016x>.ltx
  snapshot/<txid:016x>-<generation:016x>.ltx
```

A segment is transaction `txid` written by lease generation `generation`,
applied on top of the segment at `txid - 1` written by `parent generation`
(0 for transaction 1, on the empty database). The objects therefore form a
tree of histories. A snapshot is the database at one position of that tree.
All writes are conditional creates; fixed-width hex makes listing order
transaction order.

### Acknowledgement rule

A segment counts as **durable** only if its upload completed while this
node's grant was still valid (`grant.is_valid(now)` checked after the PUT
returns). `exec-durable` waits for that. An upload that completes too late is
reported as a failure, and the node stops acting as owner; the write may or
may not survive, which is what an unacknowledged write is allowed to do.

### Restore

1. The head is the newest segment of the **highest generation** in the
   listing.
2. Follow parent links back to the empty database, stopping at the first
   snapshot on the way.
3. Apply that snapshot, then the segments after it. Each segment's
   pre-apply checksum must equal the running database checksum.
4. A missing link or a checksum mismatch stops the restore: the actor is
   marked degraded and refuses events rather than silently rolling back.
5. *(Added 2026-11-07.)* The restore lists the prefix once, after
   acquiring, and fetches the objects that listing names. Every read is
   given up when the bucket stays silent for 5 s (no answer, no next chunk
   of a body, no next page of a listing) and sent again, up to three times;
   then the restore fails and the next event restores from a fresh
   listing. A request the bucket leaves hanging (one held a takeover for
   19.8 s in the real-bucket soak) costs seconds, not the client's 30 s
   per attempt. A read given up is dropped whole before anything of it is
   applied.
6. *(Added 2026-11-08.)* The restore reads up to 8 objects ahead of the
   one it applies, within 32 MiB of them by the listing's sizes (always at
   least one), and a read is also given up, and sent again, once it has
   taken 5 s plus a second per started megabyte of everything read
   alongside it (its own size included) from its request, however it
   keeps moving. An object whose size is not the listing's is refused.
   One node's restores together read at most 32 objects at once, and at
   most 256 MiB of them at once by the listing's sizes, one read taking
   at most 32 MiB of that however large its object (one kill starts many
   restores at once; a larger share would let one read hold every other
   restore behind it). Objects read wait to be applied in each restore's
   own read-ahead (memory stays per restore). A read's time starts once it
   has its turn, and counts every byte the node is reading alongside it,
   asked again while it lasts. Objects
   are still applied one at a time, in the plan's order. In the 12-hour
   soak one restore of 55 objects took 56 s, each read about a second,
   none silent for 5 s.
7. *(Added 2026-11-11.)* A read the bucket refuses with an error a resend
   may get past is sent again after a pause (0.5 s, then 1 s), within the
   same three tries: a GET changes nothing, so a resend is always safe.
   *(Corrected 2026-11-12.)* During the pause the read gives up its place
   under the node's limits of step 6 (its slot, its megabytes, its bytes
   counted in flight), which it used to hold while it only waited, and
   waits for one again before the resend; that second wait is not in the
   deadline below, as the first is not. An
   answer no resend changes (the object is gone, access is denied) still
   fails the restore at once. A restore's reads together end within one
   deadline: 30 s, plus a second per started megabyte of the objects it
   reads (the rate below which one read is given up) and a second per
   eight objects. Its clock runs while the restore waits for the bucket
   to give it the object it applies next, and only then: not during the
   listing (its length is not known before it ends; it keeps the rule of
   step 5), not while an object is applied or the file is put in place
   (local work, never cut), and not while a read waits for the node's
   shared limit on reads before it is asked for (many restores start at
   once after a kill, and a deadline counting their queue would end them
   all half-way). *(Corrected 2026-11-12.)* The deadline is sized from the
   restore's own bytes, but a read's limit (step 6) counts every megabyte
   in flight on the node, so restores reading side by side were each
   ended by their own deadline with every read inside its limit (32
   actors of 8 MiB taken over at once: 261 s per read, 39 s per restore),
   and tried again together. For each object, the seconds that other
   restores' bytes in flight added to the limits of its read's tries (the
   limit as it is, less the limit with this restore's bytes alone, most
   seen during the try) are therefore not counted, up to the time the
   restore waited for that object. What is counted for an object is then
   at most what its tries are allowed with no other restore on the node,
   so other restores' reads never end a restore; one alone on the node
   has exactly the deadline above. Worst case: the deadline above plus
   768 s per object (three tries, at most 256 s each from the node's
   256 MiB in flight), which the reads' own limits already allowed; a
   bucket that never answers still ends a read, and the restore, after
   three silences of 5 s. A restore that fails before its database is
   complete leaves the local file and its sidecar untouched (the database
   is built beside it). One that fails while putting the complete
   database in place (a local disk error: the old file is set aside and
   its sidecar removed, the new file renamed in, its sidecar written) has
   set the old file aside, and leaves no file in place or the new one
   without a sidecar. Neither is used as it is: a local file spares the
   reads only when a sidecar names the chain's head and the file's
   checksum is the one the sidecar records, so the next restore reads the
   bucket again (and, if the new file was in place, sets it aside over
   the file set aside before: one generation is kept). In every case a failed restore writes nothing to the actor's history and
   gives the lease up as a failed restore did before: the next event
   restores from a fresh listing, so it adds no ordering the protocol did
   not already have.

Why every acknowledged write is on that chain: generation `h` acquires only
after every earlier grant ran out *or was released*, and lists after
acquiring, so it sees every acknowledged upload. An acknowledgement needs the
upload to have completed while the grant was valid; a node releases only
after the actor's state is dropped, so after its last upload completed and
with nothing left to acknowledge. Either way, every acknowledged upload is in
the bucket before `h` can acquire (S3 listings are strongly consistent). The highest generation `m` in its listing restored
a chain containing everything acknowledged before `m` began (by induction),
and only `m` could acknowledge anything after that; generations between `m`
and `h` wrote nothing. So `h` restores, and builds on, a chain containing
every acknowledged write. A stale upload that lands later is on no chain
anyone built on. If nobody wrote after it, it extends the chain it was built
on and counts as a late commit, which is allowed for an unacknowledged write.
Releases make that window shorter: an upload cut short by the event's
wall-clock limit can still land after the next owner listed, if the node
gave the actor up and released right after.

The simulation (`sim/tests/madsim_replication.rs`) checks this with owners
that release (as on hibernation, shutdown and failed uploads), and catches a
node that keeps working and acknowledges after releasing.

### Snapshots and GC

Every 64 segments, the owner uploads a snapshot of its head. (Amended
2026-12-09: "or 64 MB" was never built for a strict class, which
counts segments only (`SNAPSHOT_EVERY` in `replica/snapshots.rs`). A batched class
(ADR 0034, section 7) also takes one after 64 MiB of acknowledged
segment bytes. So a strict actor's restore replays fewer than 64
segments whatever their size: an actor that commits large events
restores up to 63 of them, about 63 times its event size, after the
snapshot. The restore's time allowance grows with the bytes it reads,
about one second per MiB (`restore_time` in `replica/restore.rs`), so
such a restore is slower, not refused. A byte trigger for strict
classes is a possible later change.)
Snapshots off the current chain are never used. GC deletes segments and
snapshots that are not needed to restore the current head, after a retention
window, never on the write path.

## Alternatives

- **Start markers with fencing** (the first version of this ADR): each new
  generation writes `start/<g>` with the txid it restored to, and restore
  drops lower-generation segments above it. **The simulation broke it.** A
  marker can itself land late: generation B's marker upload is slow, B's
  grant runs out and B never runs, generation C restores without seeing it
  and builds on a segment, and then B's marker lands and fences off that
  segment. The result is a hole under C's acknowledged writes (seed 10).
  Chained keys need no markers at all.
- **Highest generation per transaction id, no links**: this cannot tell a
  stale snapshot from a current one at the same transaction.
- **A per-actor head object updated with compare-and-swap after every
  segment**: this fences exactly, but doubles the bucket round trips of every
  durable write.

## Consequences

- `sim/tests/madsim_replication.rs` runs three nodes on the real lease and
  planner code, with crashes, held traffic, skewed clocks and slow requests
  that succeed late. Over 200 seeds of 30 s: about 5,700 acknowledged writes,
  2,300 ownership changes and 97 uploads landing after their grant, with
  every acknowledged write restored. Acknowledging late uploads is caught
  (seed 20; seed 24 since snapshots record their contents and are also
  taken right after a restore, 2026-11-05). The test also fails if late
  uploads stop occurring, so it cannot pass vacuously. Garbage collection
  (ADR 0012) runs in the same simulation. Since 2026-11-07 it runs on node
  leases (ADR 0020, `wasmkeep_sim::node`, whose holds act by the server's own
  rule), with the lease on a task of its own and its writes bounded as the
  server bounds them: over 200 seeds, 7,061 acknowledged writes, 1,073
  generations, 31 uploads landing after their hold ended and 796 fences,
  every write restored (2,000 seeds: 69,952 writes, 7,892 fences);
  acknowledging late uploads is caught at seed 0, after a release at 2,
  after a lapse ended the hold at 0.
- Restore planning is a pure function of key names, in `wasmkeep-cluster`.
- Clock skew beyond the configured bound can break the acknowledgement rule,
  exactly as it can break leases. The bound is a documented operating
  requirement (NTP).
- The simulation found a harness bug on the way: restarted nodes reused reply
  tags, so a dead process's late reply could answer a new request. Tags now
  start at a random offset per client.

## Amendment of 2026-12-24: the history is read while its owner is only suspected dead

A dead node's actors are free once its lease ran out, some 15 s after its last
write. The survivors waited for that, then each restored everything at once: 30
to 50 actors with some 38 objects each, through the 32 reads a node makes at a
time. In the two-hour kill test of 0.18.2 the median restore took about 6 s.

- **A node now reads during the wait.** When somebody asks it for an actor whose
  owner looks dead or is stopping, it lists the actor's history, plans the
  restore and reads the plan's objects into memory (`replica/early.rs`). Being
  asked is enough: a write, which is refused at once, counts as a kept `GET`
  does.
- **What was read decides nothing.** After the acquisition the history is listed
  and the restore planned exactly as before, and every proof is made on that
  listing. An object read early stands in for its read only if that listing shows
  it with the same key, size, date and `ETag` as the earlier listing did
  (`EarlyObjects::take`); everything else is read. The two listings are compared
  with each other, never with the answer to a read, since a bucket may give the
  same bytes another `ETag` there. A store that names no `ETag`, or an empty one,
  gets nothing from this. The read itself is dropped if its answer gives another
  size than the listing, or another date.
- **The checksums stand behind that.** Applying an object checks the database's
  checksum before it, the file's own and the database's after it
  (`Restorer::apply`). An object of another history in the middle of the chain
  so fails the restore, and the next one has nothing read early and reads
  everything. They cannot tell for the last segment of a chain, which nothing
  follows: it is therefore never read early, and the restore asks the bucket for
  it first, while it applies the others. For a plan that is a snapshot alone,
  whose one read would be the whole restore, the comparison of the two listings
  is all there is.
- **So every rule above holds as it is.** An upload of the dying owner that lands
  before the second listing is in it, and is read; one that lands later is the
  late upload of "Why every acknowledged write is on that chain". An owner that
  was alive after all, another node that took the actor first, a collection or an
  object written anew in between cost reads, and change nothing.
- **Nothing is opened early.** The bytes are kept as the bucket gave them; those
  of an encrypted app stay sealed until the restore opens them (ADR 0051).
  Nothing is written to the disk.
- **Bounds.** 64 MiB on a node and 8 MiB for an actor. 16 actors and 16 requests
  at once on a node, listings included, which wait while restores use more than
  half of their reads. Without room left on the node nothing is begun, and nothing
  is read of an actor whose listing shows more than 4,096 objects (since 2026-12-28:
  more than that many snapshots, or segments since the newest; see the next
  amendment), nor of an object without an `ETag`. An object keeps its room until the restore applied it. The
  objects go after 45 s, and an actor is read early once in ten minutes, unless
  the node restored it since. Each surviving node may read the same actor, and
  one of them does so for nothing.
- **Measured** by `benches/takeover_load.rs`: 40 actors with 37 segments each, the
  bucket 90 ms away, three runs. The median restore went from 4.2 s to 0.2 s, and
  an actor took a write again some 16.3 s after the death at the median, not
  20.2 s. A
  real bucket lists a long history in several pages, which this bench has not.
- **What it does not help:** an actor nobody asked for during the wait, a database
  above the bounds in part, and a machine that goes silent instead of refusing
  connections, which is suspected 5 to 10 s later.

Checked by `sim/tests/madsim_early_reads.rs`: the restore applies the bytes the
bucket held at the second listing, for that listing's chain, with every
acknowledged event, whatever happens between the two. Using an object without the
comparison is caught, and so is restoring the early plan. On real nodes:
`a_restore_uses_the_history_read_while_its_owner_was_suspected`,
`an_object_that_changed_since_it_was_read_early_is_read_again`, and
`a_sealed_history_read_early_is_opened_by_the_restore`, also with a new data key
drawn in between.

## Amendment of 2026-12-28: a long history is listed in parts side by side

A bucket lists 1,000 keys a page, each page asked for after the one before. An actor
with 10,000 writes an hour has ten pages, some 0.3 s each in a bucket far away, and a
restore waited for all of them, a takeover with a tail (ADR 0046) twice. What was read
early did not help: a listing of more than 4,096 objects had nothing read.

- **A restore lists in ranges at once** (`wasmkeep_cluster::listing`,
  `replica/bucket.rs`). Snapshots come first in the order of the keys, so the first
  page that shows a segment has them all; the newest of them tells about how far the
  segments go. What lies between is cut into ranges of 900 transactions, which fit a
  page each. The ranges meet, the first begins after the last key already listed and
  the last has no end, so **every key is still asked for** and the plan is the one of
  the serial listing. Ten pages take the time of two.
- **Only where a page takes 100 ms or more.** From a server to an S3 provider in another
  town a page took 0.4 s, and 10,000 keys 0.8 s in ranges and 4.2 s page after page (the
  medians of 12 rounds in turn, 2026-12-28). A small store beside the node works on ten pages
  hardly faster than on one after the other: with 80 ms a page the ranges took longer, with
  200 ms half the time. The first page tells which it is.
- **Why not only what follows the newest snapshot**, which is one page: the newest
  snapshot may be a dead owner's. It landed late, above everything that the owner after
  it wrote, and a listing from there on misses that owner's acknowledged writes. The
  simulation finds it.
- **The pages are read at different moments, as they always were.** An object that is
  there from the first request to the last answer is listed. One that lands or goes
  meanwhile may be missing, and a plan with a hole is made again from a new listing,
  or refused, by the same rules as before.
- **The parts rest on the order of the keys,** which S3 promises: a range ends at the first
  key past it. A bucket that lists in no order (S3 directory buckets) is found out by the
  keys it gave, and listed page after page. One that gave every key in order but one, past
  the end of a range, would not be: what followed in that range would be missing.
- **The parts are an attempt,** one try each. If the bucket does not answer one of them for
  5 s, or refuses it, all is listed page after page. A bucket that works on one request
  after the other would let the last of ten wait too long each time. If all parts are asked
  for at once, a restore so waits for the first page and one silence of 5 s more than
  without parts. If the node's shared places are taken, its parts run one after the other,
  and those that were answered before the silence are listed again: at most twice the time of
  page after page, and the 5 s. The process then asks this bucket for no parts for five
  minutes, so the actors of a dead node do not each pay for it.
- **Bounds.** A listing asks for at most 64 ranges, wider ones for a longer history.
  All listings of a node share 64 places, and each has one of its own besides: a
  hundred at once are not slower than before. Requests: one page more for each
  listing in ranges.
- **What is read early is found in two requests**, however long the history: the
  snapshots, then the segments from the newest owner's newest snapshot on. That is a
  guess at what the restore will need, and may be one: what is read early decides
  nothing. A wrong guess reads for nothing, or finds no chain and reads nothing. The
  node that does not get the actor so wastes two listings and not ten.

Checked by `sim/tests/madsim_listing.rs`: owners after each other, late uploads
of the dead ones, collection beside the listing, each page at a moment of its own.
Listing from the newest snapshot on is caught, and so are ranges that do not meet and
a last range with an end. On real nodes:
`a_long_history_is_restored_whole`.

## Amendment of 2026-12-29: what a hold restored is anchored before it is told

**What was wrong.** A restore takes the newest object of the highest generation. Three holds
in a row: the first two each die with an upload on its way, the second built without the
first. The first upload lands, the third hold restores it and answers a read. Then the
second upload lands: of a later hold, so the next restore takes it, and what was read never
was. No acknowledged write is lost, but an answer is taken back.

**The rule.** A hold runs no event before what it restored is anchored
(`wasmkeep_cluster::replication::anchored`): the history is empty, or ends in this hold's own
upload, or in an upload of the hold just before, or the record was unwritten for 30 minutes
by the bucket's clock. Otherwise it first uploads one row of the host, the fence that a
delete and the alarm index already use; if that fails the event is not run (`503`, retry). A
tenure with a witness has the row held there, which is enough. An actor that ended gets no
row: one above its delete would make it look written since (ADR 0054).

**The cost.** One small upload, once per hold, before the first event of a hold whose
predecessor uploaded nothing: every second cold start of an actor that only reads. An
ordinary acquisition reads no stamp of the record, so the 30 minutes do not spare it yet. A
word in the record for "ended clean and anchored" would leave the cost to takeovers after a
crash; it is not written yet. On real nodes:
`a_read_of_a_restored_history_is_not_taken_back_by_a_late_upload`.
