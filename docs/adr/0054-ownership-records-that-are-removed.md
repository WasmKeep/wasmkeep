# 0054. Removing the ownership records of ended actors

- Status: accepted (2026-12-12), built in `0.15.0`: sections 6 and 8
  first (ungated), then sections 2 to 5 and 7, with the amendments of
  the [build](#amendments-from-the-build-2026-12-12).
- Milestone: `0.14.0` for this record; the build is `0.15.0`'s first
  carry-over, gated on the app's upgrade floor at `0.15`
  ([section 7](#7-the-gate-and-mixed-versions)).
- Follows: [ADR 0010](0010-who-may-create-an-actor.md) (`existing`),
  [ADR 0012](0012-bucket-garbage-collection.md) ("Deleted actors"),
  [ADR 0020](0020-one-lease-per-node.md) (ownership records, the removal
  of released node leases and its mark),
  [ADR 0028](0028-actors-that-end.md) (deletes, idle expiry),
  [ADR 0033](0033-data-access-export-and-online-backup.md) (backup and
  restore), [ADR 0039](0039-the-change-feed.md) (the feed),
  [ADR 0042](0042-compacting-an-idle-actors-history.md) (the idle pass
  and the idle sweep), [ADR 0043](0043-rolling-upgrades.md) (floors,
  words and the format table),
  [ADR 0045](0045-the-generation-floor-of-a-restored-app.md) (the app's
  generation floor) and
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (witnesses and tails in a record).
- Issues: #478, #479 (the paged passes), #473 (item 2), #483 (the
  ended-actor residue and fenced node leases), #521 (the durable marker),
  #600 (the lease remover: judgments, re-sweeps, `list_page`).
- Amends, when built:
  - ADR 0028, section 1, "What stays": the reset segment, its snapshot
    and the ownership record stay until the removal of
    [section 4](#4-the-removal), not for good.
  - ADR 0012, "Deleted actors": the same two objects go with the record.
  - ADR 0010, Consequences, "In a cluster, a deleted actor still counts
    as existing": only until its removal
    ([section 1](#1-what-an-ended-actors-record-still-does)).
  - ADR 0045, section 5, "Writers": the removal raises the generation
    floor too, from a node.
  - ADR 0039, "An actor missing from a complete listing": expected after
    a removal; no warning.
  - ADR 0020, the removal of released node leases: its scan of records
    ([section 8](#8-the-scan-of-the-lease-remover-and-fenced-leases)).

## Context

An ownership record (`state/<tenant>/<app>/owners/<class>/<name>`, ADR
0020) is written at an actor's first acquisition and never removed while
the app lives. A deleted actor keeps it, with its reset segment and the
snapshot at that reset (ADR 0028, ADR 0012). So does an actor that was
woken once and never wrote: a request under `open` access to a name
nobody uses leaves a record and nothing else.

So `owners/` grows with **every actor the app ever had**, and four
passes walk all of it:

| Pass | Where | What it does per pass | Issue |
|---|---|---|---|
| Removal of released node leases | `crates/wasmkeep-cluster/src/lease_removal.rs`, `records_naming` | Lists `owners/` of every app under the prefix, then one GET per record, in sequence, outside the round's budget | #478 |
| Idle expiry | `crates/wasmkeep-server/src/actor/expiry.rs`, `crates/wasmkeep-cluster/src/expiry.rs` | Lists the whole alarm index and all of `owners/<class>/` per expiring class into memory, every 10 minutes; at most 100 expiries | #479 |
| Idle sweep | `crates/wasmkeep-server/src/actor/idle_sweep.rs` | Lists all of `owners/` into a `Vec`, sorts it, builds a set of it, every 30 minutes | #473, item 2 |
| Idle expiry's deleted records | `DeletedRecords` in the server's `expiry.rs` | Remembers, in memory only, the records of actors it found deleted; after a restart or at 100,000 entries each is acquired and restored once more | #521 |

An app that ends 10,000 sessions a day adds 30,000 objects a day for
ever (#483), and every pass above costs more each day, whatever the
number of live actors. Each fix in the issues needs either a format or a
restated safety argument, so they share this one record and are built
once.

The record of an ended actor is not dead weight today. It does three
things, and each needs an answer before it can go:

1. **It carries the generation.** An actor's next generation must be
   above every generation its history ever carried (ADR 0045, Context).
   The record's generation can be higher than any key in the history:
   an acquisition that wrote nothing still raised it. Without the record,
   `seed_generation` (`crates/wasmkeep-server/src/cluster/lease_hold.rs`)
   seeds from the history keys and the app's generation floor, and could
   hand out a generation an earlier hold used.
2. **Its history's last objects stop late uploads** (ADR 0028,
   Constraints: "The last objects of a history may not go"). Without
   them, a segment from an earlier holder landing late would become the
   head of an otherwise empty history.
3. **The history makes the actor "exist"** for `existing` access in a
   cluster (`exists_in_bucket`, ADR 0010).

The bucket client has no conditional delete (`object_store` 0.14.2;
`lease_removal.rs` says so). A record cannot be deleted "only if still
this version".

## Decision

### 1. What an ended actor's record still does

| Job | Today | After this record |
|---|---|---|
| Generation | The record, never lowered | The app's generation floor (ADR 0045), raised to the record's generation **before** anything is removed ([section 4](#4-the-removal), step 3). ADR 0045 already makes every first acquisition read the floor, never cached |
| Late uploads | The reset segment and its snapshot, kept for good | Time. The removal runs only on a record not written for the **age** *A* ([section 2](#2-when-an-actor-has-ended)), and *A* is far above the bound on a late write (`LATE_WRITES`, 40 s, and the client's retries, up to about 3 minutes, as the comment on `LATE_WRITES` in `crates/wasmkeep-server/src/apps/delete.rs` says) |
| `existing` | A deleted actor exists in a cluster for good | It exists until its removal, then it is unknown again, as on a single node. A delete becomes a revocation once *A* has passed |

The third line is a change a user can see. ADR 0010 calls the current
behaviour a gap ("A delete marker would make the two agree"); this
record closes it in the direction of the single node. An app that relied
on a deleted name staying reachable under `existing` must use `open` or
an `existing:NAME` list for it. The upgrading page of `0.15` says so.

### 2. When an actor has ended

An actor has **ended** when all of these hold, checked by a holder after
its restore ([section 4](#4-the-removal), step 2):

- its database is empty by construction: either the history is empty
  (the actor never wrote), or the restored database is a delete's own,
  at the head, nothing written since (`deleted_at_head` in
  `crates/wasmkeep-cluster/src/expiry.rs`), and the history holds nothing
  older than the reset and its snapshot (the erase finished);
- the record it acquired named nobody and carried no witness and no tail
  (ADR 0046): no acknowledged write lives outside the bucket;
- the restored database names no alarm (`alarm_indexed` is absent);
- no operator delete or move request for the actor is pending (the
  node's last listing of `deletes/` and of the moves shows none);
- the record was last written more than *A* ago, by the bucket's
  last-modified time, plus the skew bound.

*A* is a node setting, `ended_record_age`, default **24 hours**, never
below 2 hours: above an operator delete request's expiry (one hour, ADR
0028, section 3), so a request left behind cannot meet a removed actor's
reset with its `operator_delete` meta gone and run again on a new one.

An actor whose guest deleted every row is not ended: its database has
tables and no delete's label. A compacted idle actor (ADR 0042) has the
same two objects as a deleted one, so the shape of a listing never
decides; only the restored database does.

### 3. The ended index: the durable marker

`state/<tenant>/<app>/ended/<class>/<name hex>/<generation, 20 digits>`,
an empty object (with the name in its body for a long name,
[amendment 18](#amendments-of-016-2026-12-15)). It is a hint: nothing is removed because it exists.

- **Written** by a holder whose release of an ended-shaped actor landed
  (a delete's own database, or nothing written and nothing restored,
  with no tail), with the generation of the hold released. After the
  release, never before: an entry whose release did not land names a
  generation the record does not, and the removal finds the record
  changed. One PUT per delete, beside the reset, the snapshot and the
  release it already costs.
- **A fresh key per hold** (the generation is in it), as the alarm index
  does (ADR 0009, rule R1): no write recreates a key a removal may be
  deleting.
- **Deleted** by the removal, after the record ([section 4](#4-the-removal),
  step 7), by any removal attempt that finds the actor not ended
  (woken and written since), and by the release of a hold that woke the
  actor ended and wrote ([amendment 16](#amendments-from-the-build-2026-12-12)):
  one DELETE, never conditional, of an exact key.
- **Lost** (the PUT failed, the node stopped): the actor is not removed
  until it is found another way ([section 5](#5-who-removes)). Liveness
  only.

This is #521's durable marker. Idle expiry lists `ended/<class>/` beside
`owners/<class>/` (its size is the actors ended within *A*, not ever)
and does not take a record whose actor has an entry: a listing shows no
record's generation, so any entry counts. An entry left behind by a wake
that wrote since is cleared by that wake's own release
([amendment 16](#amendments-from-the-build-2026-12-12)); one whose clear was
lost delays that actor's expiry until the removal pass judges it and
clears the entry, which waits for a record unwritten for *A*. A
restart then costs no acquisition per deleted actor: the memory of
`DeletedRecords` becomes an optimisation, not the only protection.

### 4. The removal

A job in the actor's mailbox, with no guest code, modelled on the expiry
job (`expire_idle`) and on the removal of released node leases (ADR
0020, amendment of 2026-11-27):

1. **Acquire** with `Owners::acquire_unchanged`: the record only if it
   names nobody and is still the version listed or read. Hold at
   generation *G*. Refused or changed: stop, nothing written.
2. **Restore and judge** by [section 2](#2-when-an-actor-has-ended).
   Not ended: delete the actor's `ended/` entries at or below the
   released generation, release as usual, stop.
3. **Raise the app's generation floor** to at least *G*, by a
   conditional write that keeps its `markers` field, only if it is
   below. The node's lease must be valid and the app's fences checked,
   as for `seed_generation`. A write that fails on its condition is read
   and tried again; one that cannot be done stops the job, which
   releases. From here, a record seeded for this actor is above *G*.
4. **Write the removal mark** over the record, `If-Match` the version
   step 1 wrote:

   ```text
   wasmkeep-owner-removed 1
   <G>
   <ms since the epoch, this node's clock>
   ```

   Exact form, decoded strictly as the record is. The mark ends the
   hold: no node writes over a mark except to finish it, so it keeps
   every acquirer off while history goes. A failed condition (the node's
   lease lapsed and another node took the actor): stop; the floor raised
   in step 3 is harmless.
5. **Delete the history**: only the exact keys listed in step 2, each of
   a generation at or below *G* (a later incarnation's keys are all
   above the floor, so never among them): every object older than the
   snapshot first (none, after step 2's check), then the snapshot, then
   the reset segment. Any prefix of these deletes leaves either an empty
   database to restore or nothing; nothing is ever left that restores
   to data in the bucket. The node's own local files of the actor are
   set aside as after a delete.
6. **Delete the mark**, unconditional, within
   `forget_delete_bound_ms`, as `cluster forget` does.
7. **Delete the `ended/` entries** of the actor at or below *G*.

**Every request of steps 3 to 7 is fenced** as the idle pass's deletes
are (ADR 0042, section 3, step 5): sent only while this node's lease is
valid and the app is neither deleted nor restoring, with a deadline
before the lease's end, checked again before each request. A remover
paused past its lease sends nothing more. A whole-app restore fences the
app's nodes and waits `LATE_WRITES` after their leases end, so no
removal's request lands in the restored state; a restore in place
collects a mark left in `owners/` with its `<G>`.

**Local files on other nodes.** Today an empty history adopts the local
database as its first snapshot (`crates/wasmkeep-server/src/replica/restore.rs`,
"Nothing in the bucket yet"). After a removal the history is empty, and
a node that held the actor before its delete, and has not restored it
since, still has the old database: it would publish it again. So, with
the app's upgrade floor at `0.15`, **an empty history adopts only a
local database that was never replicated**: one with a sidecar (it
records the position it was at, `wasmkeep_storage::local_is_at`) is set
aside as `<name>.db.replaced`. A file with no sidecar is the one case
today's rule exists for, a database from before the node joined a
cluster. *(To verify in the build: that every database a cluster node
replicated has a sidecar. If one can lack it, a node at that floor
adopts no local file for an empty history at all.)* This is a node-side
rule, so it is part of the gate of
[section 7](#7-the-gate-and-mixed-versions): no removal runs until every
live node is a `0.15` node at the floor, and a `0.14` node cannot start
after it. ADR 0028's `recreated` marker covers the same hazard for a
whole app. *(Since 0.16.1, a node that never wakes the actor again
removes its copy with a sweep of its own:
[amendment 25](#amendment-of-0161-2026-12-17).)*

**A mark met by others.** An acquisition that reads a mark younger than
`stale_mark_ms` (`lease_removal.rs`) answers unavailable and is retried,
as for a held actor: a removal takes a few requests. One older than that
is **finished** by whoever meets it, the acquirer or the removal pass,
and only after **claiming** it:

1. read the mark with its version;
2. claim it: overwrite it `If-Match` that version with the same mark
   and a new time. Only one claimer succeeds; any other stops. The
   original remover's own DELETE was bounded by `forget_delete_bound_ms`,
   which is below `stale_mark_ms`, so it has landed or will never be
   sent;
3. raise the floor to the mark's `<G>` if it is below (step 3, in case;
   by the order above it never is);
4. list the actor's history and delete only keys of a generation at or
   below `<G>`, fenced as above;
5. delete the mark, with a deadline taken before the claim, as
   `forget_finish_mark` does, and with no retry of a DELETE that got no
   answer: the next claimer finds the mark again, or finds it absent.

The acquirer then seeds a new record above the floor. Two finishers
cannot both delete: the second one's claim fails on the version the
first one wrote. What is left is a single DELETE the network holds past
its deadline ([Failure cases](#failure-cases)).

**Every reader of `owners/` learns the mark in the same release**: the
lease remover (a mark names nobody), idle expiry and the idle sweep (not
a candidate), `backup restore` in place (collects `<G>` as it collects a
record's generation, `crates/wasmkeep-cli/src/backup/restore.rs`),
`cluster verify` (counts marks older than `stale_mark_ms` as unfinished
removals), `wasmkeep status` (not an actor), the takeover and the
upgrade checks, and the traces' key families.

### 5. Who removes

- **The removal pass**, on the app's collecting node (the lowest-id
  live node announcing the word of [section 7](#7-the-gate-and-mixed-versions),
  chosen as idle expiry chooses it): every 10 minutes it lists
  `ended/` from a cursor kept in memory, at most 10 pages, and starts at
  most 1,000 removals, 4 at a time, within the pass period. Each entry is
  a candidate once its record is older than *A*: one HEAD or GET of the
  record decides, and a record changed since the entry (a later
  generation) clears the entry instead. *(Since 0.17, the classes are
  taken in turn, 4 to 16 jobs at once as many are due, with no pause
  while a backlog lasts, and the floor raised once per round:
  [amendment 26](#amendment-of-017-2026-12-18).)*
- **Idle expiry**, inline: when its job finds a deleted actor
  (`Kept("deleted")`) whose record is older than *A*, it runs steps 3 to
  7 under the hold it already has, instead of releasing.
- **The backfill**, once per app, for the records ended before the
  build, which have no `ended/` entry. `wasmkeep cluster records backfill
  --bucket <url> --app <tenant>/<app> [--yes]`, with bucket credentials
  only: it lists `owners/` page by page and, for each record older than
  *A*, lists the actor's history prefix (one LIST, first page only).
  An empty prefix, or the two-object shape of a delete or a compaction,
  gets an `ended/` entry at the record's generation (one GET of the
  record for it). It never removes anything: the nodes judge each entry
  under a hold, and a compacted live actor costs one acquisition and one
  restore, once, then its entry is cleared. It is resumable from the key
  it prints, idempotent, and refused below the floor of section 7.
  Without `--yes` it prints counts.

### 6. What each pass costs afterwards

*N* is the records that exist: live actors, plus actors ended within *A*
and not yet removed. *D* is the actors due (past their limit or due a
pass). None of the costs below depends on actors ever created.

| Pass | After this record |
|---|---|
| Idle expiry (#479) | Lists `owners/<class>/` with a cursor (`list_with_offset`), at most 10 pages a pass, and at most 10 pages of the alarm index from a cursor of its own (amendment 15). Starts up to 1,000 expiries a pass instead of 100, ending at the pass period. A full cycle of the class takes *N*/10,000 passes; the gauge planned for `0.14` (section 9) shows the backlog |
| Idle sweep (#473, item 2) | Streams the listing; keeps the oldest `JUDGED_MAX` candidates past its cursor in a bounded heap and the skip set of (key, `ETag`) capped as today. Memory is bounded by the caps, not by *N* |
| Deleted records (#521) | No acquisition for an actor with an `ended/` entry; at most *A* worth of deleted actors exist at all |
| Lease removal (#478) | [Section 8](#8-the-scan-of-the-lease-remover-and-fenced-leases) |
| The removal itself | Per ended actor, once: an acquisition (GET, PUT), a restore of an empty snapshot, the floor (GET, and a PUT only when it rises), the mark (PUT, DELETE), two DELETEs, the entry's DELETE. About 9 requests, against a GET per pass per scan for ever |

### 7. The gate and mixed versions

New in the bucket, so gated by ADR 0043's rule:

- the mark `wasmkeep-owner-removed 1` under `owners/`, which a `0.14`
  node cannot decode: it would refuse the actor;
- the `ended/` family under the app's state, which a `0.14` node skips
  in silence and whose writes it would not make;
- the generation floor written by a node, not only by the restore and
  the cleanup.

**Row in `upgrade::FORMATS`:** `wasmkeep-owner-removed 1` and
`ended/`, since `0.15`, gated on the app's upgrade floor at `0.15` and on
a capability word, **`records-removed`**, announced by every `0.15`
node. The removal pass, the inline removal, the `ended/` writes and the
backfill all check the gate (`apps::Readers::gate`, read once a pass
for the passes); a node that has not read the floor at `0.15` writes
none of them.

**Before the finalize a `0.15` node writes exactly what `0.14` does.**
The paged listings of section 6 and section 8 read differently and
write nothing new, so they ship ungated. Section 8's removal of fenced
and stale leases writes only what `0.14` already writes and reads (a
fence, the mark, its delete), each conditional; a `0.14` node beside it
finds a removed lease as after `cluster forget`. A `0.14` node therefore never
meets a mark or an `ended/` entry: none is written while it can be live,
and after the finalize it cannot start.

**What any node does with history and no record.** Every node from
`0.10` seeds from the history keys and the generation floor. A removed
actor has neither record nor history, and the floor is above its *G*:
its next record is above every generation it had. A history left
without a record (a removal that stopped in step 5, then finished by
another node) is the same case with keys: still above.

**No downgrade below the floor** (ADR 0043). A backup taken before the
finalize and restored after it is an ordinary restore: `owners/` is not
copied (ADR 0033), and the restore writes the floor.

The mixed-version script gets four lines: before the finalize, a `0.15`
node deletes an actor and writes no `ended/` entry; a `0.14` node then
takes that actor over; after the finalize, an actor deleted on `0.14` is
found by the backfill and removed; and an actor removed is created again
at a generation above the removed one.

### 8. The scan of the lease remover, and fenced leases

**The scan (#478).** The remover keeps the steps of ADR 0020's
amendment of 2026-11-27 and changes only how it finds the records naming
a node:

- it still reads the records of every app under the prefix: a node id
  is a key of the whole prefix and can move between apps, so a record
  of another app may name it as holder, witness or tail. Narrowing the
  scan to one app needs an enforced binding of node ids to apps, which
  is not decided here;
- the scan is paged with a cursor that survives rounds, bounded by the
  round's budget (`may_go_on`), with 8 GETs at a time;
- a record judged not to name the node keeps that judgment while its
  listed `ETag` is unchanged;
- an error ends the round but not the cursor.

With section 4, the records it reads are *N*, not every actor ever
created. A release that counts its own holds ("no record names me") is
not built: it cannot cover a crash, and the witness of a record is named
by another node's write.

**Fenced and stale leases (#483).** A `fenced` lease not written for the
removal period (24 hours) is removed by the same steps as a `released`
one, once no record names it. A `live` lease not written for the
removal period is first fenced by the remover, by the conditional write
a takeover already makes, and is then a fenced one. A process that was
paused and comes back finds its conditional heartbeat refused and
stops, as after any fence. Its age is judged by its `written_at` and by
the bucket's last-modified time against the latest write the listing of
`nodes/` shows, never against the remover's clock alone, so a remover
whose clock went ahead fences no live peer. A node starting under the id
whose ended lease is removed during its start check checks again over
the absence, as for a released one. What stays open: a process resumed
with a wall clock stale by more than its lease (a suspended machine, before
time sync) may write a record naming itself after its fenced lease was
removed; that record is then freed only by `cluster fence` or a start
under that id.

### 9. What `0.14` plans, not decided here

Planned for `0.14`, on issues #479, #483, #521 and #473 (item 1), and
not decided by this record: a gauge of the records past their limit that
a pass sees; a cap of their own on visits to deleted records, so a
restart cannot spend idle expiry's pass on them; the three residues
listed in ADR 0012 and the operations page; a collector of deploy
versions outside the lineage; `BACKLOGS` pruned. This record builds on
whichever of them has shipped and changes none of them; one that has not
shipped by the build stays on its issue.

## Consequences

- `owners/` and the four passes cost in proportion to what exists, not
  to what ever existed. An app that ends sessions all day reaches a
  steady size about *A* worth of endings above its live actors.
- A deleted actor's last two objects and its record go, so #483's
  residue of ended actors is gone; the deploy versions and node leases
  are covered by `0.14`'s collector and section 8.
- Under `existing`, a deleted name is unknown again after *A*.
- In an app whose history is sealed
  ([ADR 0051](0051-actor-state-encrypted-in-the-bucket.md)) nothing
  changes: the removal lists and deletes keys and never reads the
  history, so it needs no key, and it runs under a hold of the actor, as
  that record's re-sealing pass does, so the two never overlap. A local
  database adopted over an empty history (section 4, "Local files on
  other nodes") is sealed
  when it is uploaded, as any upload of that app is.
- New actors start at the app's generation floor, which now rises with
  every removal. A generation is 64 bits and grows by one per
  acquisition: no limit in sight.
- One PUT more per delete (the `ended/` entry) and about nine requests
  per removal, once.
- A delete request older than an hour that never ran is gone before *A*,
  as today.

## Alternatives

- **Keep the record, remove the history** (#483's suggestion: "the
  record alone carries the generation"). Fixes the object count, not the
  scans: the scans read `owners/`.
- **Keep everything, page the scans.** Bounded memory and requests per
  pass, but a full cycle still grows with actors ever created, and
  expiry's backlog (#479) with it. Paging is taken as well, not instead.
- **An `ended` line in the record's body.** Decoding is strict, so it is
  a fourth record version every reader must learn, and a listing cannot
  see bodies: every pass would still GET every old record to find the
  ended ones. The `ended/` entry is listable.
- **A tombstone per actor instead of the floor.** One object per removed
  actor for ever is the problem this record removes.
- **A per-class floor.** The floor is compared only within one actor's
  history (ADR 0045, section 1), so one per app is enough and already
  read by every seed.
- **Deleting the record without a mark.** Without a conditional delete,
  a wake that writes the record between the remover's read and its
  delete would lose its record while it holds the actor; the next
  acquisition would seed a second holder. The mark turns the race into
  a conditional write, as `cluster forget` does for node leases.
- **Removing at the delete itself** (no age). Late uploads of an
  earlier holder are bounded by time only; a few minutes is the bound
  today and depends on the client's retries (#522). 24 hours is far
  from it, and a dozen requests later costs nothing.
- **A release counting what names a node**, for #478: see section 8.

## Failure cases

| Case | What happens |
|---|---|
| A wake between the listing and step 1 | `acquire_unchanged` fails; nothing written |
| A wake between steps 1 and 4 | It is forwarded to the holder and queued after the job; the job's step 4 ends the hold and the queued event acquires a new actor above the floor |
| The node's lease lapses before step 4 and another node takes the actor | Step 4's condition fails; the floor was raised, which is harmless |
| The node stops after step 3 | Nothing else changed; a later pass or the expiry finds the actor again |
| The node stops after step 4 or 5 | The mark stays; after `stale_mark_ms` the pass or an acquirer finishes it |
| A remover's or a finisher's mark DELETE sent before its deadline and applied by the bucket more than the late-request bound (40 s) after it was sent, after the actor was created again (as amended: a mark is claimed only once older than the delete's deadline plus that bound plus the skew, so a DELETE applied within the bound never meets a claimed mark nor a new record) | It deletes the new record. That is worse than a node lease's mark: a holder never writes its ownership record again, so the holder of the new record keeps serving and acknowledging without one, and a second node can route to nobody, seed above the first one's keys and serve too, until the first one's next write of its record fails. Acknowledged writes of the first can then be lost. The record takes this outside its assumption, as it takes a late upload past the same bound; it goes when the client gains a conditional delete |
| A node that held the actor before its delete wakes it after the removal | The history is empty and the generation floor above 0 (raised by the removal before its deletes): its old local database is set aside, not adopted ([amendment 1](#amendments-from-the-build-2026-12-12)). If it never wakes it, its own sweep removes the copy ([amendment 25](#amendment-of-0161-2026-12-17)) |
| A remover paused between steps | Its lease lapses, and it sends nothing more; a finisher claims the mark after `stale_mark_ms`. Its deletes, if any landed late, name only keys at or below *G* |
| A late upload of an earlier holder landing after the removal | Impossible under the late-write bound with *A* at 24 hours. If it happened, the seed takes its key's generation into account, and the new actor restores that segment as it would after an erase that ran too early (ADR 0012) |
| An alarm index entry left behind by the delete | Delivered to a new, empty actor, which runs nothing (`er04`); that wake writes a record again, which is removed *A* later. The next try only reads, and removes the entry (ADR 0009, second amendment of 2026-12-23; until then every try, five minutes apart, wrote the record again) |
| A backup running during a removal | The history it lists may go during its copy, as with a concurrent erase (ADR 0012) *(to verify in the build: that the backup reports the actor rather than failing the run)* |
| A whole-app restore during a removal | The restore fences the app's nodes and waits `LATE_WRITES` after their leases end; every request of the removal is sent before its lease's end, so none lands in the restored state. A mark left is collected with `owners/` by the restore in place, which reads its `<G>` |
| The feed has not polled since the delete | It sees the actor absent and emits `deleted`, reason `absent`, without the warning |
| The generation floor unreadable | The removal stops at step 3, as every seed would; `cluster verify` names the key |

## Tests

- **Simulation** (`sim/`, the lease and replication suites): a removal
  racing a wake at each step; a crash after each step, then a finisher;
  a lease lapse between steps 1 and 4 with a takeover; the removed
  actor created again and every generation compared with all earlier
  ones (never reused). Each seen failing with the floor's raise moved
  after step 4. Two finishers of one stale mark, one of them paused
  between its read and its claim: one claim wins and the new record
  stays. A remover paused past its lease after step 4, then resumed
  after a finisher and a new incarnation's first write: the new history
  and record are untouched. A node that held the actor before its delete
  and kept its local file wakes it after the removal: the old data is
  not served (seen failing with today's empty-history adoption).
- **Cluster tests** (`crates/wasmkeep-server/tests/cluster/`): delete,
  wait *A* (shortened by the setting's test-only value), removal, then
  `owners/`, the history and `ended/` are empty for the actor; under
  `existing` the name is refused; under `open` a new actor starts at a
  generation above the removed one. A mark older than `stale_mark_ms`
  is finished by an acquisition. `backup restore` in place with a mark
  present.
- **Expiry and #521**: a collecting node restarted with 10,000 deleted
  actors acquires none of them on its next pass.
- **Lease removal and #478**: with 100,000 records, a round's GETs stay
  within its budget, and a lease named by one record is still removed
  once that record releases it.
- **Mixed versions**: the four lines of section 7.

## Soak cell

After the build, on a three-node cluster against a real bucket: an app whose class has `expire = "1h"`
and *A* at 2 hours creates and ends 20 sessions a second for 24 hours
under the usual load, with one collecting-node restart every 4 hours.
It reports: the count of `owners/` and of history objects per hour (flat
after the first *A*); LIST pages and GETs per expiry, sweep and
lease-removal pass (flat); acquisitions on the pass after each restart
(no burst); `cluster verify` clean, with no generation reused and no
unfinished mark; acknowledged writes lost (0).

## Not decided here

- A conditional delete in the bucket client, which would remove the
  residual case of the mark's late DELETE.
- Whether *A* should be per class.
- The removal of whole deploy versions and stale node ids beyond
  section 8: `0.14`'s collector and ADR 0020.
- A negative cache for `existing` misses (ADR 0010): unchanged.

## Amendments from the build (2026-12-12)

What the build found, and what it changed in the record above.

1. **Not every replicated database has a sidecar** (section 4, the first
   *to verify*). The sidecar written after an upload is a hint: written
   without an fsync (a power loss can lose or empty it), and only after
   the upload landed (a process stopped between the two leaves a file
   with history in the bucket and no sidecar). So the record's own
   fallback applies, narrowed: an empty history adopts no local database
   once the app's upgrade floor is `0.15` **and its generation floor is
   above 0** (`removal::adopts_local`; from 0.20 only the second is asked,
   ADR 0043, amendment of 2026-12-25). A removal raises the generation
   floor to its generation (at least 1) before it deletes anything, so a
   removed actor's empty history is never read beside a floor of 0, and
   an app whose generation floor is still 0 (a new bucket under an
   existing node's databases, as `single-node` describes) keeps adopting
   them. The floor is above 0 not only after a removal: a whole-app
   restore raises it to the generations it collected, and `cluster
   markers clean` folds markers into it, so in an app restored or cleaned
   before, adoption stops at the finalize to 0.15, before any removal.
   The file is set aside as `<name>.db.replaced`, never deleted. The
   floor is read only when a local file meets an empty history; no
   answer, and the restore is retried. No write the cluster acknowledged
   durably is set aside: such a write is in the bucket, or on a witness
   whose tail the restore resolves into the bucket first (ADR 0046), and
   an activation uploads its first snapshot before any event. What can
   be set aside is a database the bucket never had: a batched class's
   plain writes, and a database from before the node had a bucket (a
   single node's own durable writes) whose actor was not woken before
   the floor rose: the upgrading page says to wake those first.
2. **A backup failed its run when an actor's history went under it**
   (the second *to verify*): a relisted empty history met "actor has no
   retained history", which failed the actor and the run as partial.
   Fixed: an actor first listed with an ended shape (nothing, or one
   segment and the snapshot at it) whose relisting is empty is left out
   of the run, which completes and verifies, as if the removal had run
   before its listing.
3. **The entry's key** is `ended/<class>/<record>/<generation, 20
   digits>`, where `<record>` is the last segment of the actor's
   ownership record key as `owners/<class>/` lists it (the name escaped
   as the record's key escapes it), not the name in hex: idle expiry
   compares the two listings by key, without decoding a name.
4. **A later generation does not clear an entry.** Every delete is
   followed by its second erase (ADR 0028, #520), whose hold acquires the
   record again and releases it one generation up, writing nothing. So
   the pass does not take "the record's generation is above the entry's"
   for "written since": it judges every listed actor whose record names
   nobody, carries no pointer and is older than *A*, under a hold. The
   entries go when the judgment finds the actor written (or with an
   alarm); one not old enough, with a request pending, or with its erase
   not finished, is judged again later. An absent record clears its
   entries; a mark is finished when stale.
5. **The age also bounds a late first record.** An acquisition that read
   the record absent, then the keys and the floor, sends a conditional
   create; held by the network, it lands later, and if the record was
   removed meanwhile it would write a generation below the floor. The
   simulation found this with *A* at zero. With *A* far above any
   request's life (the late-write bound) no create sent before the
   removal's own acquisition can still land after it; the simulation
   runs with an age above its bucket's slowest request.
6. **The order of the floor and the mark.** The finisher raises the
   floor "in case", and the mark keeps every acquirer off: so a remover
   that raised the floor right after its mark, not before it, would still
   be safe. The order that matters is the floor before the mark's
   delete. The broken variant every new simulation is seen failing with
   raises the floor only after the mark's delete.
7. **Entries are written by a per-node queue**, flushed every second once
   the gate reads open, after the release's own answer said it landed (a
   release retried in the background queues it when it lands). Lost
   entries (a full queue, a stop, a closed gate) cost liveness only: the
   expiry or the backfill finds the actor.
8. **Readers of `owners/`, as built.** A mark decodes as
   `OwnerObject::Removed`, never as a record. Acquisition: young, the
   actor answers 503 and is retried; stale, finished then acquired
   again, at most once per request. An expiry's or a removal's
   acquisition and every check of "does the record still name this hold"
   take a mark as not theirs. The lease remover and `records_naming`: a
   mark names nobody. The idle sweep: a mark is counted with the held
   records. `actor where`: nobody holds it. `wasmkeep status`: not a
   record naming the node. `backup restore` in place and `cluster markers
   clean`: its `<G>` is collected as a record's generation. `cluster
   verify`: a mark older than a removal takes is a note. The traces'
   key families have `ended`.
9. **The pass period** is the expiry's (ten minutes), or
   `ended_record_age` if shorter (a test's: the command line refuses
   less than two hours; a hidden option for the mixed-version check
   goes lower, never below the late-request bound, amendment 19).
10. **The empty-history case is rare**: an activation uploads a first
    snapshot (of an empty database) before its first event, so an actor
    woken and never written has a snapshot without a delete's label, and
    is not ended; only an acquisition that never activated (an expiry's
    or a removal's own) leaves an empty history.
11. **A mark is stale later than a node lease's mark** (the review).
    A remover's DELETE of its mark sent in time and held by the network
    could land on a mark a finisher had just claimed; an acquisition then
    creates a new record over the absent key, and the finisher's own
    DELETE removes it, with no DELETE late past its deadline. So a mark
    is claimed only once older than `forget_delete_bound_ms` plus the
    late-request bound (40 s, `LATE_WRITES`) plus the skew: 51 s at the
    defaults, during which an acquisition that meets the mark answers
    503. The Failure cases row of a late DELETE is rewritten: the
    exposure is a DELETE applied past that bound, and it is worse than a
    node lease's (a holder never writes its record again).
12. **The floor's raise is fenced and never creates.** It is a
    conditional replace on the version read, `may_send` asked before each
    write, never a create over an absent floor (one deleted with its app
    is not written again).
13. **Two clocks.** The deadline of a mark's delete is a monotonic
    timer, the mark's age a wall-clock date: a suspended host stops the
    timer, and only the fence (the wall clock against the lease's end)
    then stops its requests. The same as the lease remover's.
14. **`--ended-record-age-ms-for-tests`** is hidden, for the
    mixed-version check, and unsafe below the late-request bound
    (amendment 5); a node given it says nothing of it. Since 0.16 it
    refuses a value below that bound (amendment 19).
15. **Idle expiry reads a part of the alarm index** (#479, #473): at
    most 10 pages a pass, from where the previous pass stopped, wrapping
    at its end, instead of the whole index. The index is keyed by due
    time first, so it cannot be read per class or per actor. The part
    read only spares jobs: what keeps an actor with an alarm is the
    expiry job's check of the restored database, under a hold taken
    only on the version listed (an alarm set since the listing was set
    under a hold that rewrote the record). A job that finds an alarm
    arms it on the collecting node, and a pass leaves out the records
    of actors whose alarm that node's timer holds, so such an actor is
    restored once per collector while the registration lasts, not once
    per cycle (each cycle on a `--no-alarms` collector, whose timer
    fires nothing and is not asked). Leaving a record out never expires
    an actor; a registration for an alarm since cleared on another node
    defers the actor's expiry until its time. (Since 0.16 a pass skips by
    the record's version instead, amendment 22.)
16. **A wake that writes clears the entries** (found when the cluster
    suites first ran at the 0.15 floor). Only the removal pass cleared an
    entry left by an earlier release, and it judges a record only once
    unwritten for *A*; every wake rewrites the record, a read too. So an
    actor deleted, written again, then woken more often than *A*, kept
    its old entry, and idle expiry, which takes no record with an entry,
    never expired it again (the #471 case, with removal on). Now a hold
    whose restore found the actor deleted (a delete's own database at its
    head), or that replaced its database (an operator restore), and that
    wrote (an upload of its own generation acknowledged, or a tail kept)
    clears the actor's entries at or below its generation once its
    release landed (`removal::release_clears`). A hold that shipped a
    delete's reset clears nothing, whatever its restore found: its
    release writes its own entry if ended-shaped (a `delete-self-durable`
    notes the shape too), so a delete under the waking hold never leaves
    the actor with no entry; if the actor is written again after that
    delete, its next activation notes it again. The clear is queued
    beside the entries and sent after them, once the gate reads open, and
    the queue is written once more at a clean stop, after the last
    releases and before the node lease is released: one LIST and the
    DELETEs, only for a deleted actor woken and written. A later
    generation alone still clears nothing (amendment 4): only the hold
    that saw both the deleted database and its own write decides. An
    entry is a hint, so a clear is never unsafe.

    **An erase owed past *A* is done by the pass.** A delete's second
    erase is owed in memory only, so a node that stops before it leaves
    an object older than the reset in the history; and idle expiry takes
    no actor with an entry (and never visits a class without an idle
    limit), so nothing erased it: the pass judged it "erase owed" again at
    every turn (amendment 4). Now the pass, judging that past *A*, deletes
    the actor again under its own hold, as idle expiry deletes such an
    actor: a reset and a snapshot of the pass's generation, whose own
    erase at once takes every older object (the late-landing window is
    long past at *A*), the alarm entry and operator marker carried as the
    expiry's delete carries them. Its release writes a new entry at that
    generation and a later pass removes the actor, in every class. The
    old entries stay until then. A delete that fails leaves them, and the
    next pass judges the actor again. One node's memory of a deleted
    record (`DeletedRecords`, #471) may keep its expiry skipping a version
    that is no longer the delete's until it restarts; and a history key
    that does not parse is read as a leftover, so such an actor is deleted
    again once per *A*: both cost only work.

    **A lost clear is not retried.** Nothing remembers it, and the
    actor's database is no longer a delete's at its head, so no later
    hold notes it. It is lost when the node crashes or is killed before
    the queue is written, its lease lapses (the hold's release does not
    land from that process, or the release is superseded), the gate
    reads closed, the node's queue is full or its memory of such holds is
    wiped at its bound, the stop's flush runs out of time, or an entry
    another node queued for an earlier hold lands after the clear. Such
    an actor keeps the delay this amendment removes (unbounded while it
    is woken more often than *A*) until it is deleted and written again.
    The empty-history case (amendment 10) is not covered either: a hold
    cannot tell an empty history under a record that existed from a new
    actor without a request, so such an entry waits for the pass.
17. **A delete request found carried out writes nothing once it has
    ended** (found by the first mixed-version run of 0.15's removal on
    release binaries). Every node lists the delete requests and acts on
    its copy until its next listing, so a node whose copy predated the
    end took the actor once its carrier released it, found the request
    carried out, and fenced before answering done (ADR 0028, section 3):
    an upload of its own generation above the delete's reset. The actor
    was then no longer a delete's own database at its head, the backfill
    saw three objects, and nothing ever removed it. Now a hold that finds
    the request carried out first lists the request's folder. The rule
    it relies on goes one way: **an outcome exists only after an
    acknowledged reset, or after a fence by a hold that found the request
    carried out** (nothing says the carrier wrote it before its release:
    the outcome is written outside the job, and a failed write, a drain,
    an idle release, a lapsed lease or a stop can come between). So an
    outcome beside the key, or the key gone (an expired or dropped
    request), ends it with no upload: the job deletes the key if it is
    still there and forgets the request. A key with no outcome is pending,
    and so is a listing that fails: the hold fences and writes the outcome,
    as before. A node whose `Done` (or this ending) could not write the
    outcome or delete the key keeps the actor instead of releasing it, so
    its next pass ends the request under the same hold, whose fence is
    then its own reset, with no upload. What stays: a request ended by a
    fence of another node (its carrier released the actor before the
    outcome landed), and actors fenced this way by nodes before this
    amendment, keep their record until they are deleted again (a liveness
    cost, as a lost entry is; the backfill counts them "with history").

## Amendments of 0.16 (2026-12-15)

18. **A long name is carried in its entry's body** (#610). A name whose
    escaped form is over 200 bytes is shortened with a hash in every key
    (`wasmkeep_storage::encode_segment`), so the record segment of its
    entry cannot be told back into the name, and the pass, which needs the
    actor's address to run its job in the mailbox, skipped it: such an
    actor kept its record, its two objects and its entry, as before 0.15.
    Now the node that acquired such an actor keeps its name until the
    release of that hold (by record key and generation, so a late release
    of an earlier hold leaves a later one's name; forgotten when the hold
    is superseded or ended by a removal, and the oldest evicted one at a
    time at the cap, #702), and the entry that release writes has a body,
    `wasmkeep-ended 1`, a newline, then the name to the end of the
    object (`removal::entry_body`). Every other entry is still empty, byte
    for byte as 0.15 writes it. The pass reads the bodies of an actor's
    entries only when its record segment does not decode: one listing of
    the actor's folder, then the entries from the highest generation
    down, the first whose name encodes to the record segment used. A body
    is a hint, checked against the key, so a wrong one is never used.
    Not gated: the entry is the format of section 3 under the same gate
    (`records-removed`), and a 0.15 node lists entries by key and never
    reads a body (`list_ended_page`, `ended_in_window` and
    `delete_entries` parse keys only; `cluster records backfill` writes;
    the traces classify keys; `ended/` is not in `Family::ALL`, so no
    migration copies it, `backup` copies only an app's `actors/`, and
    `app delete` lists the app's keys and deletes them).
    **Left:** an entry written without a body, by a 0.15 node or by the
    backfill, for such a name. Nothing in the bucket names that actor (the
    record carries no name), so the pass skips it as before, at the cost
    of one listing of its folder per cycle, until a 0.16 node holds the
    actor again and its release writes an entry with the name; and an
    entry with the name that a 0.15 `cluster records backfill` writes over,
    empty, at the same key. The
    backfill now leaves records named by a hash (an entry of its own at
    the record's generation would have replaced, at the same key, one a
    release wrote with the name) and counts them. Idle expiry still does
    not address such an actor: it lists records, not entries, and takes
    no record with an entry.
19. **The hidden `--ended-record-age-ms-for-tests` refuses a value below
    the late-request bound** (#611; amendment 14). Below 40 s a first
    record's create sent before a removal could land after it
    (amendment 5), so a release binary given such a value could hand out a
    generation below the floor. The mixed-version check now runs with
    45 s.
20. **Every request of a removal and of a finish is bounded** (#612): the
    floor's read and write, the mark's write, the history's listing and
    deletes, the mark's delete and the entries, each by the caller's lease
    attempt (2.67 s at the defaults, below the mark's delete deadline,
    `delete_bound_ms`, 10 s), as the server's other bucket calls are. A
    finish runs inside an acquisition, under the actor's lock, so a slow
    bucket stalled it for as long as the client's own timeout. A mark
    write with no answer in time is a write without an answer (the hold is
    released, and a mark that landed is finished once stale); a request
    after the mark with no answer leaves the mark for a finisher, and the
    mark's delete is never retried. **The claim** is bounded by the mark's
    deadline alone (the timer made before it), not by the lease attempt
    (#702): a write with no answer may still land, and a claim that lands
    dates the mark again, so the actor waits `stale_mark_ms` more before
    anyone may claim it; cut at the shorter bound on a slow bucket, every
    meeting would put the finish off again. A claim with no answer by the
    deadline can still land and date the mark once more: liveness only,
    as the mark keeps every acquirer off whatever its date.
21. **A fresh collector starts a class at a point drawn among its
    records** (#599). The cursor of each class is kept in memory (section
    6), so a restart of the collecting node, or a change of collector,
    began every class at its first record again: with restarts more often
    than a full cycle (*N*/10,000 passes), the records late in key order
    were never listed, and their actors never expired. A collector's first
    pass of a class now starts at a random point
    (`expiry::fresh_start`): a walk down the keys present, each level
    drawn among the bytes records have there (one listing of one key per
    byte, at most 48 a class), so names sharing a prefix are walked
    through it. A pass reaching the class's end wraps to its start, as
    before. The cursor is still not stored: a lost cursor costs a part of
    a cycle, not the class's tail for good. A walk whose listing failed
    draws again at the next pass (an empty class does not), and a record
    listed again for a byte the level already has (more `z`s in a row
    than the sentinel) is stepped past, not counted twice (#702).
22. **Kept for an alarm, by record version, not by a timer registration**
    (#633, #634; amendment 15). A pass left out the records of actors whose
    alarm the collecting node's timer held. A registration is never
    cleared by another node, so an actor woken elsewhere, its alarm
    cleared, kept being left out until the old time (up to the alarm's
    horizon); and a `--no-alarms` collector, whose timer fires nothing,
    was not asked, so it ran the job again every cycle and left a
    registration that never ended. Now a job that finds an alarm in the
    database remembers the record's version its release writes (as
    `DeletedRecords` does for deleted actors), and a pass skips the record
    while it is listed at that version: any later hold, on any node,
    changes it, and the actor is judged again. A `--no-alarms` collector
    remembers the same way and arms nothing. Leaving a record out never
    expires an actor. The memory is lost with a restart or a change of
    collector, after which each such actor costs one job again; with more
    than 10,000 pending alarms each kept actor still costs one job and,
    on a node that fires alarms, one registration per collector, since the
    index cannot be read per actor.
23. **The lease remover's judgments** (#600): kept by 128-bit hashes of
    the record's key and `ETag`, keyed at random per process; and a full
    page of a listing none of whose objects gives a key is an error, not
    the folder's end (it cannot happen under the prefix today).
24. **An ended actor whose entry was never written is removed** (#718;
    2026-12-16). Some deleted actors kept their record and their two
    objects for good, in a class with an idle limit until the collector
    restarted, and in a class without one for ever. They never had an
    entry for their last hold, for the reasons below, fixed here.
    - *The entry was never written.* A release is tried for a second in
      the foreground. A try cut off at that bound can still land, its
      answer lost, and the next try (in the foreground or in the
      background) then conflicts with it and comes back `Superseded`.
      Only a release that landed wrote the entry (section 3) and owed the
      delete's second erase (#472), so a delete's release ending this way
      did neither, and nothing was logged. Now a release that comes back
      `Superseded` is judged on the read of the record that found it
      superseded, made after its conflict within the release's attempt
      (`Owners::release_answer`; as built first, a second read,
      `Owners::released_at`, followed: #724). A record naming nobody at the
      hold's generation is that release: within one incarnation of the
      app only this instance writes that state, since another node's
      acquisition writes a higher generation and a removal writes its
      mark. It is then handled as a release that landed, on the version
      read: the entry, the second erase and an idle pass's continuation
      (ADR 0042, which already read back for that continuation alone) all
      follow, and the release answers `Released`. Only the frozen head's
      local evidence (ADR 0035, section 2) is kept, as for a superseded
      release: the resolver of an unresolved acquire of this instance at
      that generation also writes that state, with the head the
      acquisition recorded, not the one the hold froze. An app recreated
      while the release is pending (which may be long on a slow bucket)
      restarts its generations; what follows is then only a hint, which
      the removal judges again under its own hold, and the idle pass
      checks the app's incarnation before it deletes. Another hold's
      record, a mark or no record is superseded, as before. A read with
      no answer keeps the release pending, and the pending pass sends it
      again, as any pending release, for as long as reads go unanswered.
      A record that cannot be decoded keeps it pending too, read again
      up to 10 passes in a row, then given up as superseded (logged at
      INFO). The cost is the conflict's one GET, no more (after a lapse,
      a PUT and a GET per actor taken over). Each release
      read back as landed is logged at INFO.
      **Left:** a release whose answer was lost, after which another node
      acquires and releases the actor without writing before the read
      back: the record is at a higher generation, so the read cannot tell
      that release landed, and no entry is written. Only the fallback
      below (in a class with an idle limit) or the backfill heals it.
    - *The entry was written and lost.* A queued entry whose write failed
      was dropped at debug level, as were the queue's entries when the
      gate read got no answer. Now a failed write is put back on the
      queue, up to 60 rounds (a minute or more), unless a clear queued
      after it covers it; a gate read with no answer keeps the queue; a
      dropped entry is logged at WARN. A gate read closed still drops
      them (no entry before the finalize).
    - *The fallback gave up.* Idle expiry visiting such an actor found it
      deleted and compact, but younger than `ended_record_age` (every
      release rewrites the record, which restarts its age). It kept the
      actor and remembered the version its release wrote, so every later
      pass skipped it, and only a restart of the collector let it look
      again. Now that visit also notes the actor ended-shaped at its head
      (as a delete does), so the release of its hold, a restore that
      writes nothing, writes the entry at that hold's generation. The
      removal pass then removes the actor once its record is old enough,
      if the delete's own entry was never written or was lost. This entry
      is written as any other (retried as above): if its write is given
      up, later visits still skip the actor until the collector restarts,
      and the backfill finds it. This is logged at INFO.
    Neither loses data: no acknowledged write is lost and no generation
    is reused; each affected actor kept one record, two small objects
    and no entry. On a cluster that has such actors already,
    `wasmkeep cluster records backfill` writes their entries; in a class
    with an idle limit, the next visit of a 0.16 collector does too.

## Amendment of 0.16.1 (2026-12-17)

25. **Every node reclaims its own copies of a removed actor** (#719).
    The removal deletes the bucket's objects and the collecting node's
    own files of the actor (step 5). Every other node that held the actor
    before kept its copy (the database, its WAL, its sidecar) until it
    woke the actor again, when the empty history set the copy aside
    ([section 4](#4-the-removal), "Local files on other nodes",
    [amendment 1](#amendments-from-the-build-2026-12-12)). An actor that
    was removed is seldom woken again, so these copies stayed for good. A
    24 h soak of `0.15.0` left about 1,200 databases on each node that was
    not the collector, mostly of the shortest-lived class.

    **Who.** Each node, for its own app folder, by a sweep against the
    bucket (`actor/reclaim.rs`). These alternatives were rejected:
    - A sweep at a node's start only: a node that runs for weeks would
      keep every copy until its next start.
    - The removal entries: a removal deletes its entries, so a node that
      lists `ended/` afterwards learns nothing, and listing it before
      would race the removal.
    - A later acquire: that already sets the copy aside, and the actors
      that leak are the ones never acquired again.

    **This bucket root only.** A sidecar records a position (generation,
    txid, checksum), not the bucket it is a position of. The app folder
    is the same whatever bucket or prefix the node is given. A node can
    keep databases written to one root and be given another: a supported
    case while that root's generation floor is 0, when they are adopted.
    It can also see its bucket rolled back outside `backup restore`. In
    both cases the new root has no record and no history for those
    actors, and its removals raise its floor past their sidecars. Without
    a root check the sweep would delete the only copy, where before a
    wake set it aside, which an operator could recover.

    So the root is named and bound locally:
    - The app's control folder gets one new object,
      `apps/<tenant>/<app>/reclaim-root`. A `0.16.1` node that finds it
      absent writes it (create-only) with a random id:
      `wasmkeep-reclaim-root 1`, a newline, the id, a newline. It is
      reset, and so written again with another id, by an app delete and
      by a restore's abort or undo. A bucket cloned outside WasmKeep
      carries the same id: there only the rule on a floor gone down
      (below) protects.
    - The node names its root as its place (the store, the prefix, the
      app: known without a request) and that id. It keeps a marker
      `.reclaim` in its folder of databases, written through a temporary
      file and fsynced. The marker holds that name, a time, and the
      highest generation floor the node has read there.
    - A copy is reclaimed only if its sidecar was written after the
      marker's time, that is, by this node replicating to this root.
    - A node whose marker names another root, or a root whose generation
      floor went down (a rollback), writes the marker again, its time
      after every file in the folder then (the later of now and the
      newest file's time, plus a millisecond, so a clock stepped back
      cannot date an older file after it). No copy written before is
      ever reclaimed: such copies stay as before, until a wake sets them
      aside.
    - A marker must never outlive a stay on another root: back on the
      first root, the sidecars written meanwhile would be newer than its
      time. So, with no request:
      - at the node's start, before it serves, and at every pass, a
        marker whose place is not this node's is removed;
      - a pass that finds the app below the upgrade floor of `0.15` (no
        removal runs there) removes the marker, and reads and writes
        nothing else for the reclaim: neither the object nor the
        generation floor.
      What is left: a node given another root at the same place (the
      same store, prefix and app, as a bucket replaced under the same
      name) that leaves it before a pass there removed or rewrote the
      marker (none confirmed the root, or the node stopped before its
      first pass read the upgrade floor). Its sidecars written there are
      dated after the old marker's time.
    - The marker is written at the first pass that confirms the root,
      which runs at the node's start, beside its first events: a sidecar
      written before that pass is older than the marker's time, and kept.
    - Copies written before a node first ran `0.16.1` are not reclaimed
      either, since nothing tells which root they belong to. An operator
      may remove them.

    **The pass.** It runs every expiry period (10 minutes) on every node.
    The node lease and the app's markers are checked before the root's id
    is read or written, so a fenced node, or an app deleted or restoring,
    never creates it. A pass goes on to the files only while all of the
    following hold:
    - the node lease is valid;
    - the app is neither deleted nor restoring, and still at this
      runtime's epoch (its `recreated` and `restored` markers, read as the
      idle pass reads them);
    - the app is at the removal's floors: its upgrade floor at `0.15` and
      its generation floor *F* above 0.

    Each cycle takes one listing of the app folder, sorted, and walks it
    1,000 files a pass. Within that slice, a database is a candidate only
    if all of these hold, checked from the listing in hand and two `stat`s
    per file:
    - its name can be told back (a long name shortened with a hash
      cannot);
    - it is unmodified for `ended_record_age` plus the skew bound;
    - its sidecar parses at a generation at or below *F* and was written
      after the marker's time;
    - no copy set aside by a restore is beside it.

    A sidecar left without its database is a candidate too. A candidate
    costs one HEAD of its record, and only an absent record goes on to a
    job. A job is started only while the node has two resident slots to
    spare, since a job never makes room by evicting a resident actor.

    A verdict that keeps a file is remembered by the file's sizes and
    times. If only the file can change the verdict (changed since its
    sidecar), it holds until the file changes. If the bucket can change it
    (a record, a history), it holds for 6 passes.

    **The job.** It runs in *X*'s mailbox. It runs no guest code and
    acquires nothing, so no acquisition, restore, delete or move of *X* on
    this node runs beside it. It removes the files only if all of these
    still hold:
    - *X* is not resident, held, parked or open here, and has no socket;
    - its record is absent;
    - its history lists empty;
    - the node lease is valid and the app's markers are as above;
    - the database is the exact copy its sidecar records (no WAL pending,
      the recorded checksum: `wasmkeep_storage::local_is_at`), still
      within the bounds above;
    - there is no copy set aside beside it.

    Then the set goes in this order: the restore's temporary file, the
    sidecar's temporary file, the WAL, the shared memory, the database,
    an fsync, and the sidecar last, fsynced (`ActorFiles::reclaim`). A
    reclaim cut short leaves either an exact copy with its sidecar or a
    sidecar alone, both of which the next pass reclaims. It never leaves a
    database without the sidecar that tells it is a copy: such a database
    would be kept for good. An accepted job runs to its end even if the
    pass stops waiting, so the mailbox takes no other job of *X* before
    its blocking delete returns. The mailbox is hibernated afterwards
    unless a request is waiting.

    **Why it is safe.** The copy holds what this node's replication last
    recorded at its sidecar's position. For a strict or batched class, the
    bucket's history held that. For a `peer-held` class (ADR 0046), the
    sidecar is written at the witness's answer, before the bucket has the
    segment, so only the ownership record, which names the witness's tail
    until it is uploaded, protects those writes. A record absent with an
    empty history therefore means nothing holds *X*: there is no head for
    a copy to be reused at (reuse needs that exact head), and no tail on a
    witness. A restore over an empty history at these floors would set the
    copy aside, never adopt it. A file changed since its sidecar holds
    writes that were never recorded, so it is kept.

    The generation floor is not what keeps a newer incarnation's copy
    safe: such a copy has a record, or a history, or both. The floor check
    only keeps copies newer than what the root knows, as after a rollback.
    The marker, not the floor, binds a copy to this root. The race with an
    acquisition on the same node is closed by the mailbox. Another node
    seeding *X* again between the reads leaves this node's file stale, not
    needed.

    A whole-app restore in place leaves an actor created after the backup
    with no record and no history. The restore stops the app's nodes, and
    each removes its whole app folder before it serves the restored app
    (`AppRef::prepare_local`, `tests/cluster/restore.rs`). So the sweep
    never meets a file from before the restore.

    **Bounded.** A pass costs:
    - the floors, the app's four markers and the marker file;
    - at most 1,000 entries, each two `stat`s and a sidecar read;
    - one HEAD per candidate without a standing verdict;
    - for an absent record: one more HEAD, a LIST, the four markers again,
      and a read of the whole database for its checksum.

    Four jobs run at once, each waited for 60 s at most. A removed actor's
    copy on a node with *L* local databases is reclaimed within *L*/1,000
    passes (rounded up), plus 6 passes if a verdict was standing. This
    counts from its removal, which itself waits `ended_record_age` after
    the last write. A node with 10,000 local databases makes at most
    10,000 HEADs every 100 minutes, fewer with the remembered verdicts: the
    cost follows the databases a node keeps, not the actors ever created.

    **Counted** as `wasmkeep_local_reclaimed_total` and
    `wasmkeep_local_reclaimed_bytes_total`, and logged at INFO per actor.

    **No gate.** The one new object is written and read by `0.16.1` nodes
    only; older nodes do not read it. A `0.16.1` node beside older ones
    reclaims its own copies; theirs stay, as before.

    **Left.** These keep their files, as before, and an operator may
    remove them:
    - a copy whose sidecar was lost;
    - a copy changed since its sidecar (a WAL pending, or another
      checksum);
    - a copy set aside by a restore;
    - a copy written before this node bound itself to the root;
    - an actor whose name is shortened with a hash;
    - files of a class no longer deployed (the job runs in the class's
      mailbox).

    **Not modelled in `sim/`.** The rule's safety rests on the mailbox's
    order on one node and on exact-head reuse. The removal simulation
    already checks the other side: `l` never serves its old file.

    **Tests.** In `removal.rs`:
    - `a_removed_actors_files_on_a_node_that_held_it_before_are_reclaimed`
      (with the counter);
    - `a_live_actors_stale_copy_on_another_node_is_kept`;
    - `a_copy_with_a_history_or_writes_never_uploaded_is_kept` (a
      history, a record, a write never uploaded);
    - `a_copy_written_to_another_bucket_root_is_kept`;
    - `a_copy_written_on_a_root_below_0_15_is_kept_back_on_the_first`;
    - `a_copy_written_on_a_root_never_confirmed_is_kept_back_on_the_first`.

    In `witness_takeover.rs`: `a_peer_held_backlog_is_not_reclaimed`.
    `actor/reclaim.rs` has the unit tests.

## Amendment of 0.17 (2026-12-18)

26. **The removal pass keeps up with a backlog** (#669). Measured on
    `0.15.0`, one collector removed about 1,780 actors an hour at most
    while a backlog lasted: four jobs at once of about 4 s each, a pass
    cut at its 10-minute period and then a sleep of another period. The
    ended index was followed in key order, so one class's backlog of
    2,665 actors held another class's ended actors about 1.5 h past their
    age. Per removal the pass also sent about 23 GETs and 4.8 LISTs. Five
    changes, in the server's pass only (`actor/removal.rs`) and in the
    pure rules of `wasmkeep_cluster::removal`:
    - **Classes in turn.** Each deployed class's folder of the index
      (`ended/<class>/`) is listed from a cursor of its own, at most ten
      pages a class a pass. The actors listed are taken in rounds of at
      most 64 (`removal::ROUND`), one from each class in turn
      (`removal::in_turn`). A class's backlog no longer holds back the
      classes that sort after it: each class gets a share of every round.
    - **Jobs at once grow with what is due.** A round runs as many jobs
      at once as it found actors due, from 4 to 16 (`removal::jobs_for`).
      A job restores its actor, and a deleted actor's snapshot takes one
      of the node's 32 restore reads at once (`RESTORE_READS`), so the
      jobs take at most half of them and the requests' restores keep the
      other half. Above 4 a round uses only the resident room the node has
      to spare, two slots kept free, because a job holds a resident slot
      while it runs and a removal never makes room by evicting an actor
      in use. The room is read again as each job starts, as the reclaim
      reads it: a job finding none left while four or more of the round
      run waits until room is made or fewer than four run. No due actor
      is passed over for want of room, and a node with none to spare
      runs four, as before.
    - **No pause while a backlog lasts.** A pass cut short (at its cap of
      1,000 jobs, at its time, or at a class's page limit) after it
      removed some actors is followed by the next at once, not after a
      period (`removal::waits_after`), until every class has wrapped (its
      end listed, or its listing failed) since the last pause: then the
      pass waits a period however much is left, so even long classes of
      different lengths with a trickle of due actors rest once a cycle of
      the index. A pass that reached every class's end, met only entries
      not due yet, or whose jobs all failed or were refused, waits a
      period as before: 10,000 entries not due yet are not listed and
      read in a loop, and a bucket that refuses every removal is not
      asked again at once. The cost of a pass followed at once is bounded
      by what it removed: at worst, a pass that removed one actor listed
      ten pages of each class.
    - **The generation floor raised once per round**, before any removal
      of the round. The pass has read each due actor's record, and a
      removal acquires the record only unchanged since that read
      (`acquire_unchanged`), at one generation above it. So the round
      knows the highest generation any of its removals can hold
      (`removal::round_floor`; a record at the last generation cannot be
      held, so it counts for nothing there and its own removal fails
      alone). It raises the app's floor to that generation
      (`Cluster::cover_floor`) and starts the round's jobs only after this
      answers. Three outcomes: the floor is at least that generation; the
      floor is 0 (below); or the raise was refused or failed, and the
      round starts none of its jobs. Each would otherwise take its actor,
      fail at its own raise and release it, which writes the record again
      and puts its removal off by a whole *A*. Its actors are examined
      again by the next pass, after a period. The raise is the one of step 3, under the same
      fence (this node's lease valid in its current epoch with a request's
      time to spare, the app's tombstone not seen, a floor never created,
      `markers` kept), after the app's markers are read as each job reads
      them before its own requests: neither deleted nor restoring, nor
      recreated or restored since this runtime began
      (`Cluster::removal_app_epoch_ok`, the check of the reclaim and the
      idle pass). Idle expiry's inline removals read them the same way.

      **Only from a floor already above 0**
      (`removal::raise_floor_above_zero`). The first raise of an app's
      floor turns off the adoption of a local database over an empty
      history ([section 4](#4-the-removal), `adopts_local`). Made by a
      round, before any judgment, it would set aside a database that was
      never uploaded, and the removal would then find nothing local and
      remove the actor. So, while the floor reads 0, the round raises
      nothing and each job raises the floor itself after its judgment, as
      before. The protection lasts as it did before 0.17: until the app's
      first removal raised the floor above 0. From then on no local
      database is adopted over an empty history, the pass's or not.

      Each job then skips step 3 only if its own hold's generation is at
      or below what the round raised, and only in the lease epoch the
      raise was made in. Otherwise (a raise without an answer, a lapse
      since, a record changed between the read and the acquisition, so
      the acquisition fails anyway) it raises the floor itself, as
      before.

      **Why the order of section 4 still holds.** Step 3's rule is that
      the floor is at least *G* before the mark at *G* is written. A raise
      answered before the job began is before its mark. The floor does not
      go down while this node's lease lasts in the epoch of the raise.
      Its writers:
      - a removal's and a finish's raise (`raise_floor`) and the
        conditional raise of `generation_floor::raise` only raise it;
      - a node creates it only when it is absent
        (`generation_floor::create_if_empty`), and a removal's raise never
        creates it. That create deletes the floor it just made when the
        app's tombstone appears meanwhile; the app is then deleted, and
        the tombstone fences every request of a removal;
      - an app delete deletes it. Then no request of a removal is sent
        (the app's tombstone in the fence), and an app created again is
        `recreated`, which each job's read of the markers refuses;
      - a restore in place deletes it with the app's state and writes it
        again, higher (`generation_floor::raise` over the absent floor), with
        no node of the app live (ADR 0045, section 2), so this node's
        epoch ends first, and the app is then `restored`, which each
        job's read of the markers refuses as well.

      What the round raised is given to that round's jobs only, never
      stored, and each trusts it only in the lease epoch it was raised
      in. A job held in a later epoch (a lapse since) raises the floor
      itself. A restarted collector raises it again.

      **A floor raised higher than a removal needed is harmless.** This
      happens for a candidate judged not ended, or changed since. The
      floor only bounds a seeded record from below (ADR 0045). Live
      actors' records are above it or are acquired one generation up
      from their own. A floor already above 0 already turned off the
      adoption of local databases, so a higher one changes nothing there.
      The reclaim of local copies (amendment 25) keeps sidecars above the
      floor. A higher floor makes more copies candidates there, but each
      is still reclaimed only with its record absent and its history
      empty. Idle expiry's inline removal and a
      finisher raise the floor themselves, as before.
    - **Fewer reads per removal where the pass holds the answer.**
      - The floor's GET, and its PUT whenever it rose, go from once per
        removal to once per round.
      - A record read and found written within `ended_record_age` is
        remembered: its class, its record segment, the generation of its
        highest entry, and the time before which it cannot be due (its
        last write, the age and the skew bound, on this node's clock). It
        is not read again before then, unless a higher entry is listed.
        Every write of a record makes it younger, so a record cannot be
        due earlier than remembered. Skipping it only puts its removal
        off, never brings it forward. At most 100,000 records are
        remembered. When full, the records due since are dropped once a
        pass at most, so a full set is not scanned per record. Past the
        cap a record is simply read again each cycle, one GET more: at 20
        removals a second with the day's age, about 1.7 million records
        are written and not due yet at once, so most of them are then read
        once a cycle, as before 0.17. The memory is lost with a restart;
        a node that stops collecting and later collects again goes on
        from it.
      - A stale mark met by a record's read is finished at most four at a
        time in a round, as before 0.17.
      - The record's second read, by the acquisition, stays: it is the
        read the conditional write is made on.

    **The bound reached**, by the constants, not measured. Throughput is
    the jobs at once divided by one removal's wall time. On the test
    cluster of #669 one removal took about 4 s, so:
    - with 16 jobs, about 4 removals a second, 14,400 an hour;
    - on a node with little resident room to spare, 4 jobs, about 3,600
      an hour, against about 1,780, since the pause went;
    - at most 1,000 jobs a pass, with the next pass at once.

    That is below the 20 removals a second (72,000 an hour) of #669's
    soak criterion, which this amendment does not close: what a real
    cluster reaches, with removals shorter than 4 s, is still to be
    measured.

    Requests per removal: the floor's GET leaves every removal but the
    first of a round. A record not due is read once until it can be due,
    not once per pass.

    **No gate, no new format.** The pass writes nothing a removal did not
    write before: the same floor, mark and deletes. A `0.16` collector and
    a `0.17` one remove alike; only the collector, one node at a time,
    runs the pass.

    **Tests.**
    - In `wasmkeep_cluster::removal`: `a_floor_its_round_raised_is_not_read_again`,
      `a_round_raises_only_a_floor_already_above_zero`,
      `jobs_grow_with_what_is_due_into_the_room_to_spare`,
      `classes_are_taken_in_turn`,
      `a_round_raises_the_floor_to_the_highest_generation_it_can_hold`,
      `a_pass_cut_short_while_removing_is_followed_at_once` (with the
      wait once every class wrapped).
    - In the server: `a_full_young_set_is_pruned_once_a_pass`
      (`actor/removal.rs`); `a_round_floor_is_not_trusted_after_a_lapse`
      (`cluster/tests.rs`: the floor lowered after a lapse, two actors
      held in the new epoch each raise it before their mark);
      `removal_jobs_leave_half_the_restore_reads` (`replica/tests.rs`).
    - In the cluster tests (`removal.rs`):
      `a_backlog_larger_than_a_pass_falls_class_by_class_with_no_pause`
      has 2,400 ended actors in one class and three in a class that
      sorts after it. Fewer than a pass's 1,000 of the first class are
      deleted before the last of the three (in the order the deletes were
      sent); the backlog never stands still for half a period while it
      lasts; and the floor gets fewer requests than a quarter of the
      removals. `a_round_leaves_a_never_uploaded_local_database_to_be_adopted`:
      in an app whose floor is 0, an actor with a database on the
      collecting node that was never uploaded keeps its record.
      `no_removal_runs_once_the_app_was_recreated_since_the_node_started`:
      neither the round's raise nor a removal is made.
      `a_round_whose_raise_failed_starts_no_job`: with the floor
      unreadable, the ended actors' records are not written again, and
      they are removed once it reads.
      `a_collector_killed_right_after_its_rounds_raise_breaks_no_order`,
      `a_collector_killed_mid_round_after_two_marks_breaks_no_order` and
      `a_collector_killed_at_its_first_mark_delete_breaks_no_order`: the
      collector is killed in a round of eight actors (after the round's
      raise, after its second mark, at its first mark's delete), another
      node collects, and the collector starts again. The bucket checks, as
      each request lands, that no mark at *G* is written or deleted over
      a floor below *G* and that no generation is written again. A round
      whose jobs run before its raise fails all three.
    - In `sim/tests/madsim_removal.rs`: half the remover's removals are
      preceded by a round's raise, the rest rely on an earlier one (below
      their generation once the actor was taken since). Now and then the
      remover stops right after a round's raise and starts again,
      remembering none. The broken variant that trusts any raise of its
      round, even below its own generation, is caught (a generation
      reused). The simulation has one actor, so its round is one
      removal.

## Amendments of 0.16.1 (2026-12-18)

27. **Entries of a name shortened with a hash** (#702; amendment 18).
    - *No body, no reads.* An actor whose record segment is shortened
      with a hash and whose entries are all empty (written by a 0.15 node
      or by the backfill) cost the pass a listing of its folder and a GET
      of each entry on every pass, outside its cap of jobs. The pass now
      takes each entry's size from its listing of the class's folder
      (`list_ended_class_page`), and looks for the name only if an entry
      of the actor listed has a body; the lookup itself lists every page of
      the actor's folder, as before, and reads only entries with a body. Entries of one actor split across two pages or rounds
      are examined as two actors; a part with no body looks for no name,
      and the part with one does. A size never clears anything.
    - *Absent record, entries cleared with no name.* The pass reads an
      actor's record by its class and record segment (the entry's key,
      `Cluster::record_key`, the same key as `owner_key`), before it needs
      the name. A record not found clears the actor's entries at or below
      the highest listed, as it did for a name told back, so the entries
      of a hashed actor whose record is gone no longer stay for good.
      Only a record read as not found clears; a read with no answer does
      nothing. **Left:** a hashed actor with only empty entries and a
      record costs one GET of its record per pass, as any actor the pass
      cannot remove does, until a 0.16 node deletes it again and its
      release writes an entry with the name.
    - *An entry with a body is written for longer.* A write of an entry
      with a body that fails is put back on the queue for 3,600 rounds
      (an hour or more), not 60: nothing else finds such an actor, since
      idle expiry and the backfill leave hashed records. A late write is
      safe: an entry is a hint (section 3), and nothing is removed until
      the removal judges the actor again under its own hold, which clears
      the entries of one it finds not ended. A later hold's clear sent
      before the late write leaves a stale entry. It stays until a removal
      judges the actor (a pass that finds it young, held or in use
      leaves it), and while it stays idle expiry would skip the actor;
      but only an actor whose name is shortened with a hash has an entry
      with a body, and expiry never takes those. The clear check of a
      round still covers only clears of that round.
      **Left:** an entry with a body that is dropped anyway (the queue
      full, a gate read closed, the node stopped before the flush, or the
      hour of failed writes) leaves its actor with its record and its two
      objects until it is deleted again; amendments 7 and 24 said that
      expiry or the backfill finds it, which is not so for these. The
      warning logged for such a drop now says so.
28. **Idle expiry's memory evicts one record, and alarm visits have a cap
    of their own** (#702; amendment 22). The records idle expiry
    remembers (those it found deleted, and those kept for an alarm in
    the actor's database) were all forgotten at once at 100,000, so every
    one was visited again. Now the record noted longest ago is forgotten,
    one at a time; forgetting one costs only its next visit, which judges
    the actor again (a conditional acquisition, a restore, a check for an
    alarm). Visits that keep an actor for an alarm (`Kept("alarm")`) now
    spend a cap of their own, 1,000 a pass (`Budget::alarmed`), as visits
    to deleted actors do, not the pass's 1,000 expiries: a collector that
    restarted, remembering none of them, still reaches the actors behind
    them in the same pass. A pass whose alarm cap is spent stops, and
    the next pass goes on from its cursor.

## Amendment of 2026-12-19 (unreleased)

29. **A crashed node that records still name is not swept for again**
    (#600; section 8, amendment 23). A lease kept because a record names
    its node was swept for again at each hold-back (ten minutes), for
    good: with judgments kept by `ETag`, about *N*/1,000 listing requests
    each time per such node. The remover now keeps, for the lease's
    version that sweep answered for, the key of what named it (the first
    record naming the node, or the first object that is not a record).
    Due again at that version, that key alone is read, 64 keys a round
    at most (at least one), with the sweep's parallelism. The key read
    longest ago (or never) goes first, so the keys past the bound are the
    first read in the next rounds: with *K* such keys each is read within
    about *K* / 64 rounds of its lease being due (a lowest-key order would
    leave the highest keys unread for good once more than about 64 times
    a hold-back's rounds still name their nodes). While
    it still names the node (holder, witness or tail), or is still not a
    record, the lease is held back again and no sweep is begun for it.
    Gone, or naming the node no longer, the key is forgotten and the lease
    goes to the next sweep, as any due lease: that read never clears a
    lease, since another record may name the node. It judges the body
    read, not its `ETag`, so a record rewritten that still names the node
    keeps the lease too. A read that fails stops the round, as any failed
    request. A lease written since gets a full sweep. The keys are kept
    in memory only: a restart or a change of remover sweeps once more.

## Amendment of 2026-12-19 (unreleased, #661)

30. **One fence directly above an operator delete** (sections 2, 3
    and 5, amendment 17). A second hold can find the request still
    pending without an outcome, or find an older request covered by the
    same marker. It must still fence before answering done (ADR 0028,
    section 3). Keep the ordinary fence segment. Shipping another reset
    would change the bucket time used to order deletes and restores.

    When this fence advances a delete at the head by one transaction
    into a later generation, the holder notes the new position for its
    release. As for a reset, only a matching acknowledged position with
    no tail earns the entry. For older releases, the backfill also
    offers an entry for exactly a segment, its snapshot and one direct
    child in a higher generation. A live actor can have this shape too.
    The entry authorizes only a visit.

    Under the unchanged acquisition and age rules, after restore, the
    removal pass accepts that exact history only when the child is the
    restored head, the delete label names its parent by transaction and
    generation, and the host's `owner_fence` names the child's generation.
    A fresh delete carries no fence row. A later guest write would
    advance the head again. To exclude work batched into the same
    segment, require the operator delete marker, only the host tables
    and their index, no alarm and only metadata a delete and fence can
    leave. Even an empty guest table or an initialization marker rules
    this out. All other checks in section 2 still apply. Extra segments,
    another snapshot or an unknown key disqualify this exception.
    Idle expiry's delete test and the removal protocol are unchanged.

    The cluster test replays a pending request on a second node. The
    removal simulation starts half its seeds with the extra history key
    and exercises failures during removal after judgment.

## Amendment of 2026-12-22 (0.17.6)

31. **The sweep's judgement leaves no fence above a delete** (section 2,
    amendment 30). ADR 0030's sweep takes a deleted actor an hour and a
    day after its delete, and fenced each time. Amendment 30 accepts one
    fence above an operator delete only, so an actor deleted any other way,
    or judged twice, was "written" for good: its record and history stayed,
    and a class with an idle limit deleted it again at each limit. A
    judgement that finds the delete done now writes nothing to the history.
    Where an earlier hold's upload could still land above the delete, it
    waits instead (ADR 0030).
    It still rewrites the ownership record, by its acquisition and its
    release, so the removal counts its age from the last judgement: two for
    a delete that was acknowledged, three for one that was not (one that
    gives no answer is asked again), then no more, since every sweep record
    ends or ages out and only a delete writes another. An actor already fenced this way is removed after its
    next delete, which idle expiry makes for a class with a limit;
    otherwise it stays, as before.

## Amendment of 2026-12-23

32. **An expiry pass that outlasts its period still gets on** (section 6).
    A pass starts no visit once its period has passed, and its listings
    count. When the listings alone took the period, the pass visited
    nobody and left its cursor in place, and so did every pass after it:
    nothing expired for as long as the listings stayed that slow. At the
    period as built, ten minutes, that takes a bucket that answers each of
    about a hundred requests in seconds. A pass now lists at least one
    class and visits at least one round (100 actors at most) of what it
    found due, so its cursor moves; the period ends it after that. Passes
    still never overlap, each waiting a period after the one before ended,
    and one that outlasted its period is logged. The removal pass already
    examined a round before it looked at the time.

## Amendment of 2026-12-24

33. **A restore removes the file it replaces if the bucket holds exactly
    that** (issue #484, item 5). A node keeps the database of every actor it
    ran until the actor is removed ([amendment 25](#amendment-of-0161-2026-12-17)).
    When the actor comes back, the restore puts a new file in its place.
    The old one was removed only if the chain just replayed held its
    position. That chain starts at the newest snapshot, and an actor that
    slept after a write elsewhere has one at its head
    ([ADR 0042](0042-compacting-an-idle-actors-history.md)): so nearly every
    return set the old file aside, and a copy set aside never replaces
    another. Measured on `0d7ae5e4`, four rolling upgrades of three nodes and
    one actor at work on the next node meanwhile: four full copies on one
    node, three on each other.

    **The proof.** The file's sidecar names a position and a checksum. The
    file holds nothing the bucket does not hold if:
    - its WAL is empty or absent, and its own checksum is the sidecar's;
    - the position is on the chain of the history the restore plans: replayed
      just now, or below the snapshot it starts from, reached from there by
      each listed segment's parent. A position that is merely listed is not
      enough: an upload that landed after its hold ended stays listed, off
      the chain, until a later snapshot passes it;
    - the bucket's object at that position ends with the same checksum. So a
      bucket put back to an earlier point, whose generations rise again over
      the same numbers, proves nothing.

    It compares content: no time, no count, and nothing remembered between
    two restores. It works on files of any version. Below the snapshot it
    costs one GET of 16 bytes, asked alongside the last objects of the
    restore. In an app that may be encrypted, the object is read whole, for
    its checksum is sealed too, and only up to 8 MiB: a larger one, a first
    snapshot say, would be downloaded at every return to compare 8 bytes, so
    the file is set aside instead. A restore waits 2 s for that answer past its
    own reads. Without one, the file is set aside, as is any file not proven.

    So an actor back while the bucket still lists the position its file is
    at (the retention window, one hour by default) leaves nothing: that is a
    rolling upgrade, and the same four now leave none. One back later still
    leaves a copy each time.

    **What is never removed so**: a write only a witness held and
    `actor accept-loss` gave up ([ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)).
    The later history was not built on it, so the file stays while the actor
    is elsewhere, and is set aside when it wakes on that node.

    **Setting a file aside.** The copy is `<name>.db.replaced.<n>`, `n` being
    the time in milliseconds, with no listing of the class's folder. The name
    is made by a hard link, which fails if it exists: two in one millisecond,
    or a clock put back, take the next number. The steps, each fsynced before
    the next:
    1. the sidecar goes: no restore uses the file from then on, so nothing
       writes to it under two names;
    2. the database, then its WAL, are linked under the copy's names;
    3. the database's own name goes;
    4. the WAL's own name goes.

    A crash leaves the database and its WAL together under one name or the
    other, so the start's scan for alarms opens none without its WAL. A file
    with a second link tells of a run cut short: the next restore looks for
    the other name, by a listing in that case only, and goes on. If a start
    checkpointed the WAL meanwhile, the copy's older link to it goes. Where no
    link can be made, the restore does as before: a listing, the next number,
    two renames. The removal of a proven file takes the sidecar last, so a
    crash leaves an exact copy or a sidecar alone, never a file to set aside.

    What is left, for a node put back on `0.18` after a crash in the middle
    of these steps. Nothing is lost in either:
    - between steps 3 and 4, it finds a WAL alone beside a copy that has its
      own, and refuses the actor there until the WAL without a database is
      removed;
    - in step 2, once the database is linked and before its WAL is, it renames
      both to the next number. `.replaced.<n>` is then the database without
      its WAL, beside a whole copy numbered `n + 1`: whoever recovers takes
      the one that has a `-wal`.

    The proof rests on the file's checksum covering every page of it, which
    it does (`WalCapture::start`; but the one page at 1 GiB that SQLite never
    uses), and copies are never opened by the start's scan, which takes only
    names that end in `.db` (`db_files`).

    **Counted**: `wasmkeep_local_copies` and `wasmkeep_local_copies_bytes`,
    the copies set aside on this node's disk, from a listing at the start and
    once an hour. Copies already there stay, and
    [cluster.md](../operate/cluster.md#copies-a-restore-set-aside) says which may be
    removed.

    **Considered and dropped: proof by descent**, for an actor back after the
    window: a later generation wrote, and it built on whatever the bucket had
    acknowledged. It needs the sidecar to say who acknowledged (the word `b`,
    [ADR 0043](0043-rolling-upgrades.md)), and it needs the bucket never to
    have been put back in between. A counter object raised by each node, times
    of files, and times not watched were each added for that, and each reading
    found one more order of a stop, a rollback and a start that they missed.
    It was the only part that would have deleted a file by something other
    than its content. With it go the option to drop copies of actors that
    moved away under disk pressure, which rested on it, and dropping copies by
    age, which costs downloads and proves nothing. Nothing reads the word `b`.

    **Next, in a release of its own: collection says what it collects.** A
    node lets an actor go at the last position it wrote or installed, which is
    nearly always the last of a generation. Before collection deletes below a
    snapshot, it would write the last position of each generation it removes,
    with its checksum, into one small object of the actor's history, the last
    64 at most. An old file is then judged by the same proof against that
    list: the same position, the same checksum.
    - No word, no counter and no clock, and files of any version.
    - Right after a bucket is put back: the list goes back with it, and
      generations that rise again have other checksums.
    - A tail given up is never on the chain, so never in the list.

    To settle first:
    - older versions list the history and must skip the object's name;
    - collection has a position's checksum only from the object: a GET for
      each generation, or the checksum kept from the restore and the uploads;
    - the list is written before the deletes, by a holder whose lease is
      valid, and a second writer must not lose entries;
    - the removal of an ended actor deletes the object with the others, and
      a backup and a restore carry it;
    - in an encrypted app the checksums are sealed too;
    - a file older than 64 generations stays;
    - a file last written in the middle of a generation (its node cut off
      before its last uploads were acknowledged) is not in the list, and
      stays.

## Amendment of 2026-12-24

34. **The mark's DELETE is one request, also for the bucket's client** (section 4). The
    text says that it is never sent again without an answer. The client under it did
    send it again: after a 5xx, for minutes, though the first may have taken effect. An
    acquirer that found the record gone had created it by then, and the repeat erased
    it under its owner. The node sends this request through a client that repeats
    nothing (`Store::delete_once`, `ClusterConfig::store_once`), whose attempts count at
    a stop as those of the other do (ADR 0020). An error leaves the mark, or its absence,
    to a finisher. The simulation answers a DELETE that took effect with a 502 now and
    then, and its client repeats it.

    **Every DELETE and every overwriting PUT of a node has a row here.** A bucket applies
    a request again when the client repeats it, and later than it was sent when the
    network holds it. A new one belongs in this table before it is merged, with the
    reason why neither does harm. "Never written again" means: no later write uses that
    key.

    | Key | Request | Why a repeat or a late one does no harm |
    |---|---|---|
    | `owners/`: the mark of a removal | DELETE | It would, since the next owner creates the record at the same key. Sent once (`delete_once`), given up at the mark's deadline |
    | `owners/`, `nodes/` (the lease, which is the heartbeat too), `generation-floor`, `current` of the app and of the secrets | PUT | Each has a condition: a repeat that comes too late is refused. Its writer reads what is there before it judges a refusal |
    | `nodes/`: the mark of a removed lease | DELETE | Given up after 10 s; a node creates that lease again only 15 s after the mark at the earliest |
    | `actors/`: history | DELETE | Never written again: a key names its generation and transaction. A restore of the whole app may write one again, and waits longer than such a request lives. Those of a clean-up (below a snapshot) are not waited for by a stop either: nobody reads such a key again ([a complete stop](../protocols/leases.md#a-complete-stop)) |
    | `actors/`: history | PUT | Create only, and under the lease |
    | `alarms/`: an entry | PUT, DELETE | Never written again: each has a tag of its own. The PUT writes the same empty body. The DELETE runs under the lease, for the restore of a whole app |
    | `ended/`: an entry | PUT, DELETE | Named by the generation of the hold that wrote it: the PUT writes the same empty body, and an entry that is missing or left over only delays a removal |
    | `moves/`, `deletes/`, `restores/`: a request with an id, its outcome, its staged database | PUT, DELETE | Never written again: the id is new for each. In an app whose floor is below 0.14 a move has none, and a repeat can take a later request for the same move away: ask again |
    | `control/changed` | PUT | Only its change counts: one more look at the requests |
    | `blobs/`: a file | PUT, DELETE | It would, since the actor's next owner writes the same key. Runs under the lease (`Gate::send`): it is asked before each repeat. A write over a file names the version it replaces. A DELETE, or the end of a multipart upload, that was already sent when its event was cut stays possible: the release does not wait for it |
    | `blobs/`: the files of an incarnation that ended; `blob-sweeps/`: its record | DELETE | Never written again: the incarnation is in the key |
    | `blob-usage`: the app's count of bytes | PUT | An older count holds until the next one |
    | `secrets/`: a sealed version | DELETE | Never written again: numbers only go up |
    | `tls/`: `account`, and a hostname's `order` and `current`; a sealed object that `secrets rotate-key` seals again | PUT | On the version that its writer read, or create only: a repeat that comes too late is refused, also when the object was deleted meanwhile. After a refusal its writer reads what is there |
    | `tls/<host>/cert/`: a certificate | DELETE | Never written again: a number is above every one that is there, above the current one, and above the time by the bucket's clock in milliseconds. The last three and the current one stay. The clock is for an app that is deleted, when none of them stays, and made again: a late DELETE of the first one's names nothing of the second |
    | `tls/<host>/key/`: the key of an attempt | DELETE | Never written again: the attempt's id is drawn for each. It goes when `order`, read after the listing, does not name the attempt |
    | `tls/<host>/challenge/`: an answer | DELETE | Only 30 days after it was written. An authority may name a token again while the name is unproven, which ends well before; the object is the same then |
    | `probe/` | PUT, DELETE | Named at random for each check. `probe/delete/<tenant>/<app>`, which `app delete` writes, is only put: a late one makes a `--recreate` wait longer |

    Commands that write to the bucket themselves have the same duty. Of `wasmkeep deploy`,
    the collection and the removal of a tombstone (`--recreate`) go through a client that
    repeats nothing (`AppRef::with_collector_store`).

## Amendment of 2026-12-25

35. **There is no backfill any more** (0.20). It wrote the entries of the actors that ended before
    0.15; who never ran it, up to 0.19, keeps their records and last history, a few small objects
    each. It also found an actor whose entry was dropped after a minute of failed writes (#718). So
    every entry is now tried for an hour, as those of a name shortened with a hash were (#702). One that
    is dropped after that, or because 100,000 wait, leaves its actor's record until idle expiry finds it
    or the actor is deleted again.

## Amendment of 2026-12-31

36. **An unused copy of an actor that exists goes if it is what the record
    names** (#484, item 5). Actors that sleep or move leave their database
    on every node they ran on, until the disk is full. The sweep of
    amendment 25 now takes those too, in the same job and with the same
    checks of the root, the marker, the lease, the app and the file.

    **The proof** compares content, as amendment 33 does:
    - the ownership record names the copy's exact position **with its
      checksum**, and no witness and no tail;
    - the history listed now makes a whole plan by restore's own judge,
      with nothing left out, and that plan ends at the same position;
    - in an encrypted app, each object of the plan is one that the app
      still takes, by its first bytes;
    - the record is read again after the listing and is unchanged.

    So a bucket put back to an earlier point proves nothing: its generations
    count over the same numbers, with other checksums. The generation floor
    has no part in it. It guards the case of no record, and an actor that
    lives can be the first of its app, with the floor at zero.

    **When.** Nobody used the copy for seven days (`--local-copy-retention-secs`,
    an hour at least, or `never`), or for an hour while the disk is short.
    The use is the newest time of the database, its WAL and its sidecar. The
    end of a use that wrote nothing moves the database's time, so nothing is
    kept in memory and a restart changes nothing. The time decides when a
    copy goes, never whether it may.

    **Considered and dropped: a proof by the links**, for a copy older than
    the record. Following each segment's parent from the head to the copy's
    generation proves positions, not content, so a bucket put back defeats
    it. Comparing the object's checksum as well mends that, but the links are
    collected after an hour, and a copy waits for seven days. Such a copy
    stays, until collection says what it collects (amendment 33, "Next").

    **Cost.** For each copy old enough: one read of the record, remembered for
    a day if the copy stays. One that goes: a listing and six small reads
    more, and the first bytes of the plan's objects in an encrypted app. The
    next wake on that node downloads the actor.
