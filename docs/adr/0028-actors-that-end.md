# 0028. Actors that end

- Status: accepted (2026-11-14), built in 0.4.2. Sections 1 to 3 (what a deleted actor
  is, the durable delete, the operator delete) are built with this
  record; sections 4 (idle expiry) and 5 (deleting an app) were decided
  here and built in the change after it, with the dated notes at the end
  of each section where the code made a choice the text left open. Revised after an
  adversarial review: a request's outcome written beside it (the key going
  away proves nothing), the fence before a request found carried out is
  reported done, sockets closed only once the delete will run, the marker
  holding the request's id, and a single node's failed durable delete no
  longer reported done on a retry.
- Amended by [ADR 0014](0014-draining-a-node-and-moving-an-actor.md)'s
  amendment of 2026-11-14 (fewer listings at rest): delete requests are
  listed with the other intents when `control/changed` changes, or every
  60 s, not every period. See "Note of 2026-11-14: fewer listings" at the
  end.
- Amended by [ADR 0034](0034-batched-plain-writes.md) (proposed 2026-11-15, accepted and shipped in 0.5.0): a reset (every delete) is uploaded only at the acknowledged head with nothing in flight; a batched actor flushes first.
- Amended 2026-12-18, for 0.17 ([ADR 0056](0056-storage-efficiency.md),
  option 3): from the app's floor 0.17 a node reads
  the tombstone and the app's other keys when its change marker changed,
  and every minute, not every period. See "Amendment of 2026-12-18" at
  the end.
- Date: 2026-11-14
- Release: [0.4.2](../../ROADMAP.md)
- Amends: [ADR 0002](0002-wasmkeep-actor-wit-v0.1.md) (one function added
  to `storage`, `delete-self-durable`, under `wasmkeep:actor@0.2.0`),
  [ADR 0014](0014-draining-a-node-and-moving-an-actor.md) and
  [ADR 0017](0017-moving-one-actor.md) (a second kind of request beside
  moves), [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md)
  (a new family under an app's root, `deletes/`).
- Follows: [ADR 0007](0007-replication-protocol.md),
  [ADR 0012](0012-bucket-garbage-collection.md) (a delete is a reset
  segment, then everything before it is erased),
  [ADR 0020](0020-one-lease-per-node.md) (who may write it).

## Context

Today an actor ends only when its own code calls `storage.delete-self`.
At the end of that event the host:

1. clears the alarm in the node's timer and, under `existing` or
   `internal`, closes the actor's WebSockets with 1000;
2. replicates the event's writes, then removes the local database files;
3. uploads a **reset segment**: one segment holding every page of an
   empty database, built on the current head at the holder's generation,
   so the current chain ends in the empty state (`Replica::ship_reset`);
4. uploads a snapshot of the empty database at that position
   (`SnapshotKind::AfterDelete`) and, once it is acknowledged, collects
   everything before it whatever the retention window (`erase`, ADR 0012);
5. removes the alarm's index entry, only once the reset is in the bucket.

If the files cannot be removed, the empty database is built in scratch
space instead and the actor is given up, so its next event restores from
the bucket, which sets the stale file aside (its sidecar no longer
matches). If the upload in step 3 fails, the actor is given up too: the
delete is lost, and the next event restores the data. `delete-self`
returns nothing and the event's answer has usually gone before step 3:
the caller cannot know.

What is missing (ROADMAP, "actors that end"):

1. an operator cannot delete an actor;
2. no delete is durable: none is answered only once the bucket holds it;
3. an actor nobody uses is kept for good (sessions, carts, rooms);
4. an app cannot be deleted as a whole: `docs/cluster.md` says to stop
   its nodes and remove two prefixes by hand.

Constraints the code imposes:

- The command line holds bucket credentials only (`deploy`, `actor
  move`, `cluster drain`): it never calls a node.
- Only the actor's holder may write its history (ADR 0007, 0020): a
  delete is a write.
- An event's response goes out as soon as the guest sets it, before the
  event ends (`ActorState::request`): a delete recorded at the end of the
  event cannot hold the answer back.
- The last objects of a history may not go: `highest_generation_in_bucket`
  puts an actor's first ownership record above them (ADR 0020, section
  6), and without them a late upload from an earlier holder would become
  the head.

## Decision

### 1. What a deleted actor is

A deleted actor is **a history whose current chain ends in a reset**:
the reset segment and the snapshot of the empty database at its
position. Nothing new is written to mark it: this is what `delete-self`
already leaves, and every rule that protects an acknowledged write
protects it.

- **Who writes it.** Only a holder, through `ensure_owner`: acquire (a
  conditional write of the ownership record at a new generation, ADR
  0020), restore, then the reset on the restored head. Every delete in
  this record, the guest's, the durable one and the operator's, goes
  through the one routine that writes it (`ActorState::delete_now`).
- **What stays.** The reset segment and its snapshot, for good, and the
  ownership record, whose generation never goes down. Erasing (ADR 0012,
  `erase`) removes everything before the snapshot and never these two.
- **What a later event sees.** A new, empty actor at the same address:
  the restore gives the empty database, `on-init` runs again (its marker
  went with the data), no alarm is pending. Under `existing` the address
  still exists in a cluster, as ADR 0010 says ("a delete is not a
  revocation"); a marker the existence check could read is left open
  (below).
- **Why nothing brings the data back.**
  - *Restores* follow the chain from the newest segment of the highest
    generation (ADR 0007). The reset was written by the newest holder,
    so an upload from an earlier holder landing late is on no chain built
    after it. A delete is acknowledged only if its upload completed while
    the hold was valid, the same rule as `exec-durable`: a later holder
    lists after acquiring, so it sees it.
  - *Local files* on another node (an earlier holder's) are used only if
    they are exactly the bucket's head (`Replica::restore`); after a
    reset they are not, and are set aside as `<name>.db.replaced`.
  - *Collection* erases only after the snapshot at the reset is
    acknowledged, with the holder's generation check of ADR 0012, and
    never deletes the reset or that snapshot.
  - *Alarms*: the timer forgets the alarm at once; the index entry goes
    only once the reset is recorded. An entry left behind is delivered to
    an actor that has no alarm, which runs nothing (`er04` in
    `tests/cluster/alarms.rs`).
  - *Moves and takes* restore from the bucket like any acquisition.

### 2. The durable delete: `storage.delete-self-durable`

One function is added to the `storage` interface, after `delete-self`:

```wit
delete-self-durable: func() -> result<_, sql-error>;
```

The package stays `wasmkeep:actor@0.2.0`: an addition keeps the version
([languages](../build/languages.md#upgrading-an-sdk)), and a component built before
links as it did. A component that imports it needs a host of this
release.

It deletes the actor **inside the call**, as `exec-durable` writes
inside its call, so that the answer can follow it:

- **In a cluster** it uploads the reset (built from an empty database in
  scratch space) on the replica's head while the hold is valid, and
  returns `ok` only once the bucket acknowledged it. On a single node it
  closes the database, removes its files (the WAL first, then the
  database) and fsyncs the directory. If that fails it answers
  `internal`, storage stays refused (the database is closed), a retry
  removes the files again and answers by its own outcome, and the end of
  the event removes them as `delete-self` does. On a single node a
  `delete-self` whose files cannot be removed is not done: no bucket
  records an empty actor, so the files that stay are its state and its
  next event opens them (perhaps without their WAL, which goes first).
  It is logged as an error and counted in
  `wasmkeep_actor_delete_failures_total{how="self"}`, never in the deletes
  done.
- **After `ok`** the actor is deleted. Storage calls later in the same
  event are refused with `not-allowed` ("deleted in this event"),
  `get-alarm` returns none and `set-alarm` and `clear-alarm` do nothing.
  The rest happens when the event ends, as after `delete-self`: the timer
  and sockets as in step 1 of the context, the local files, the snapshot
  at the reset and the erase, the alarm index entry. The actor is then
  given up, so the next event restores the empty database from the bucket.
- **`not-allowed`** inside an open transaction: nothing changes. Commit
  or roll back first.
- **`internal`** (in a cluster): not known to be durable. The upload may still land
  (a request the client gave up on), so the actor may or may not be
  deleted. Replication stops for the actor as after a failed
  `exec-durable`, the event's local writes are not kept, and the next
  event restores whatever the bucket holds. Calling it again is safe.
- `delete-self` itself is unchanged: replicated when the event ends, and
  lost if that upload fails.

SDKs: Rust `storage::delete_self_durable() -> Result<(), SqlError>`, and
TypeScript `storage.deleteSelfDurable()`, which throws the `SqlError`.
The others (Python, Go, C, Zig, D, MoonBit) come later; the API
reference lists them as missing until then.

### 3. The operator delete: `wasmkeep actor delete`

```bash
wasmkeep actor delete --app acme/shop cart/u-1842 --bucket s3://b/p
```

**A request object**, as `actor move` writes (ADR 0017), and not a call
to a node: the command line has bucket credentials only, and a call
would need to find the owner, which a request lets the cluster do.

- **Key**: `state/<tenant>/<app>/deletes/<class>/<name hex>/<id>` under
  the app's root (ADR 0022), empty body. `<id>` is 16 hex digits the
  command draws for each request, so a node that carried a request out
  deletes exactly its key: a second `actor delete` of the same actor
  writes a key of its own, and is never acknowledged by the first one's
  completion (one shared key would be, if it were written again just
  before the node deleted it). The key's last-modified time *T* (the
  bucket's clock) orders requests for the same actor.
- **Listed** by every node of the app on its control pass, once per
  heartbeat period (3 s), beside the moves: one more LIST per node per
  pass. Nodes of other apps never list it.
- **Expiry**: one hour by the bucket's clock, after which the next node
  that lists it deletes it. A request is done long before that unless no
  node of the app serves the class, or none can hold the actor.

**What the command refuses** (0.19), before it writes a request: the keeper of a
sharded map ([ADR 0049](0049-sharding-on-the-directory.md)) and a directory
([ADR 0040](0040-directory-broadcast-groups-and-the-reconnecting-room.md)) that name
an actor whose history is there and is not a delete's own. It tells by the tables of
the SDKs in the actor's database, not by a name. A node does not check: `app delete`
and an actor's own `delete-self` are not concerned.

**Who acts**, on each pass, at most 16 requests at a time per node, each
in its own task:

1. **The owner**: the node that holds the actor (resident, with a valid
   hold), keeps its record parked (ADR 0024), or has its sockets. It
   queues the delete job in the actor's mailbox, after the events already
   queued.
2. **Nobody**: the record names nobody, or a node that is not live in
   this node's view. Any node serving the class queues the job; its
   acquire is the ordinary conditional one, so one node wins and the
   others find the actor held and leave it to that owner on their next
   pass. A record naming a dead node is free only by ADR 0020, section 2
   (ttl plus grace after that node's last write, or a fence): no fence is
   needed, and `wasmkeep cluster fence` makes it sooner.
3. **Another live node** holds it: nothing here; that node acts.

A draining node acts only on actors it holds; a node that does not serve
the class leaves the request to those that do.

**The delete job**, in the actor's mailbox, runs no guest code (no
instance, no `on-init`):

1. Forget any learned owner. If the actor does not exist (no local
   database and nothing in the bucket), the request is done: "no such
   actor".
2. `ensure_owner`: acquire and restore, or nothing if already held.
   Refused (another node holds it, this node is draining or moving it, the
   bucket did not answer, the secrets cannot be opened): the request
   stays for a later pass.
3. **Replays.** The database's host meta `operator_delete` holds the
   time and id of the last request carried out, `<T> <id>`. If it is
   later than this request's *T*, or this very request (same *T* and id;
   a bucket with second precision gives two requests the same *T*), the
   request was already carried out (its key could not be deleted, or two
   nodes listed it). It is reported done only after the **fence**: an
   upload of this hold's that ends the history (`ActorState::fence`, as
   before removing stale alarm entries). What a restore read is the state
   only once that upload is in: until then a reset that landed late, never
   acknowledged, could be read here while an earlier holder's upload,
   landing later still, becomes the history without it
   (`a_delete_read_back_is_the_state_only_once_the_reader_uploads`).
4. **Sockets**, only now that the delete will run: any still open or
   closing are closed with **1000 "actor deleted"** and the job answers
   `Busy`. Their close events run in the mailbox; the pass waits up to
   5 s for them and queues the job once more. A request already carried
   out never touches the sockets of the actor created since.
5. The delete routine of section 1, with `operator_delete = <T> <id>` in
   the empty database the reset carries. Right before, still under the
   hold, the request's folder is listed once more, and nothing is deleted
   unless the request is still there with no outcome (amendment of
   2026-12-24). A `delete-self` later carries
   the value over to its own empty database, so a request left behind
   never deletes an actor created after it was carried out. (A node from
   before this record does not carry it: during a rolling upgrade, a
   request whose key could not be deleted can run again on an actor that
   such a node deleted and recreated.)
6. **Done** once the reset is acknowledged: the node writes the
   request's **outcome** beside it, `<id>.done` (`<id>.absent` for no such
   actor), then deletes the request, then hibernates the stub (the hold is
   released). If the outcome cannot be written, the request stays for the
   next pass. The snapshot at the reset and the erase are made before the
   actor is given up, the erase bounded by one upload budget, since it
   holds the actor's mailbox. A failed snapshot leaves old history
   objects in the bucket, which no restore uses, until the actor writes
   again (`wasmkeep_history_collect_failures_total`). An erase that does
   not finish, out of attempts or cut at its budget, is owed to the idle
   pass (ADR 0042) that the delete's own release queues: due at once
   (past the clock skew bound) and deleting at a zero window, as the
   erase would have, not one retention window later. It is owed only if
   that release's acknowledged head is still the snapshot at the reset;
   a write since keeps the ordinary window for what it wrote. The same
   holds after `delete-self` and `delete-self-durable`. From 0.13.1 every
   delete owes that pass, its erase finished or not, and it is due
   `late_landing` (30 s) after the release rather than at once: an upload
   given up on before the delete (a snapshot's one attempt past its
   bound) may still land after the erase, and the pass removes it (ADR
   0042, amendment of 2026-12-09). From 0.14.0, for a class without an
   idle limit, that pass, once done, also queues the erase once more a
   retention window after the release, the pass the release would
   otherwise have had (ADR 0042, amendment of 2026-12-11). The idle pass
   cannot finish it when idle compaction is off, when its queue is full,
   when the node restarts first (the queue is in memory), when the
   release's answer is lost (it never learns the version it wrote), when
   the release landed before the erase gave up (a `delete-self` whose
   files went erases in the background while the actor stays resident),
   or when the actor is acquired again first: the history then stays
   until the actor writes again and a later snapshot collects it. For a
   class with an idle limit, the next idle expiry visit deletes the actor
   again while anything is left below the reset (ADR 0042, amendment of
   2026-12-09). Outcomes remain readable and expire after the request TTL (one hour).

**By the actor's state:**

| State | What happens |
| --- | --- |
| Resident here | The job after the queued events; it closes the sockets, their close events run, then it deletes. |
| Hibernated (record released) | Any serving node acquires and restores, then deletes. |
| Parked with sockets (ADR 0024) | The parking node's job wakes it, closes the sockets (their close events run here) and deletes. |
| Resident on another live node | That node acts. |
| Being moved (ADR 0017) | The old owner forwards to the target (`Elsewhere`), so the job is refused there and runs on the target once it holds the actor. |
| Being taken over (owner died) | The record is not free until ADR 0020 says so; then one node acquires and deletes. |
| Restore failing | The job is refused; the request stays until it expires. |

**Sockets: 1000, not 1012.** 1012 tells a client to reconnect, and an
open class would recreate the actor at once from that reconnect. 1000 is
what `delete-self` sends. The operator delete closes every socket of the
actor, open classes included: the operator asked for it to end.

**The command** checks the request before writing it: the actor must
have a history in the bucket (otherwise "no such actor", nothing is
written), and the tenant's layout must be the one of 0.4.0 (as `actor
move`). It then writes the key and waits for its outcome: by default up
to 60 s (`--wait SECS`, at most 3000, below the request's expiry;
`--no-wait` returns at once). `.done` within the wait: it prints
"Deleted" and retains the outcome. `.absent`: "no such actor", non-zero.
`.superseded`: the actor was replaced after submission, non-zero; its data
is left intact. `.expired` (from 0.19): a node came to it once it was older than a
request may live, and did not carry it out; whether another node had is not known,
non-zero. `--resume ID` reads the original operation without filing
a request.
The request gone with no outcome (expired, by a node's clock, or not an
actor address): "dropped", non-zero, nothing known to be deleted. Still
there: non-zero, "requested; the cluster keeps trying until <T + 1 h>".
A request is acknowledged only by its outcome, written after the reset
was recorded, so a "Deleted" is never followed by the data coming back;
the key going away alone acknowledges nothing.

**Mixed versions.** A node from before this record never lists `deletes/`.
During a rolling upgrade the request waits until an upgraded node holds
the actor or finds it free, then runs; the command reports it pending if
that takes longer than its wait.

**Moves.** A delete and a move of the same actor do not conflict: each
runs where the actor is held. A move of a deleted actor moves an empty
actor.

**Metrics.** `wasmkeep_actor_deletes_total{how}` counts deletes recorded,
by `how`: `self` (`delete-self`), `self_durable` (`delete-self-durable`)
and `operator` (`actor delete`). `wasmkeep_actor_delete_failures_total{how}`
counts those that failed to be recorded (the actor was given up, its data
still in the bucket).

### 4. Idle expiry

A class may say how long an actor of it may stay idle before it is
deleted:

```toml
[classes.carts]
expire-after-idle = "7d"
```

and `wasmkeep deploy --expire-after-idle carts=7d` (the same rules as
`--access`: per class, kept by later deploys that do not name it,
`carts=` removes it). It is part of the app version, so a rollback
restores it. The minimum is one hour; seconds, minutes, hours and days.

- **Activity** is any event that runs the actor's code: a request, a
  call, an alarm, a WebSocket open, message or close. An actor with a
  **pending alarm** is never expired (the alarm is activity to come), nor
  one with an **open socket** (its record is held or parked).
- **Finding idle actors cheaply.** An actor writes its ownership record
  when it is acquired and when it hibernates (the release). A record that
  names nobody and was last modified more than `expire-after-idle` ago is
  an actor idle that long, plus the idle timeout. (Amended on 2026-12-24: the
  largest clock skew that the leases allow and one second are added to the limit. A
  collector's clock may be ahead of the bucket's, and a listing leaves out the fraction
  of a second; an actor could go up to that much early.) So one LIST of
  `owners/<class>/` gives every candidate with its last-modified time,
  without reading a body, and one LIST of `alarms/` gives the actors
  with an alarm to leave alone.
- **Who collects.** One node per app: the live node with the lowest id
  that serves the class, once every 10 minutes, at most 100 expiries per
  pass and four at a time. Another node takes over when that one stops
  heartbeating.
- **Races with a wake.** The expiry is the operator delete's job with
  one more condition: its acquire must find the record exactly as the
  listing showed it (same last-modified time and holder). A wake since
  then rewrote the record, so the acquire loses or the condition fails,
  and nothing is deleted. Once the expiring node holds the actor, an
  event arriving elsewhere is forwarded to it and queued after the job:
  it finds a new empty actor, as any event after the expiry would.
- **Metrics**: `wasmkeep_actor_deletes_total{how="expired"}`, and the
  candidates found per pass.

*Note, 2026-11-14, as built.*

- **"The record exactly as the listing showed it"** is its version: the
  listing's `ETag` (quotes and a weak marker aside) must equal the one the
  expiry's own read returns, and that read must name nobody; the
  conditional write is `If-Match` on that read
  (`Owners::acquire_unchanged`). One read decides and conditions the
  write, so a wake between a check and the acquire cannot slip through. A
  last-modified time has a precision of a second on S3 and is not
  returned by the read the acquire uses; an `ETag` changes with every
  write. A listing without an `ETag` expires nothing.
- **The job never takes a hold it has.** An actor resident, parked or
  with a socket on the collecting node is not a candidate's victim, and
  the job's acquire never counts a hold already there. After the restore
  the job reads the database's own alarm: the `alarms/` listing is a
  filter, an entry missing from it never deletes an actor with an alarm.
  The operator delete's marker is carried over, as `delete-self` does.
- **The pass's clock is read before the listing**, so a listing slow to
  come back never makes a record look idler than it was.
- **Records found changed or held** are not tried again at that version
  (long-resident actors have old records that the listing cannot tell
  from released ones), so they do not take each pass's budget.
- **The collector** is the lowest id among this node and the live peers
  of the app that serve (not draining, not suspected) and announce the
  heartbeat word `ends`; a node behind on deploys or before its tombstone
  check runs no pass.
- **Format.** A limit is the manifest line `expire <class> <seconds>`,
  in format 4, written only for a version with a limit (a version without
  one keeps its bytes and id). Nodes announce `ends` on heartbeat line 11;
  a deploy writing format 4 is refused while a live node of the app does
  not, as format 3 is for `front`.
- **One node, no cluster**: nothing expires (no ownership records). A
  name whose encoded form was shortened with a hash cannot be told back
  from its record key and is never expired.
- Simulated by `madsim_expiry` (expiry passes racing wakes and alarms, two
  broken variants caught); cluster tests in `tests/cluster/expiry.rs` and
  `websockets.rs`.

### 5. Deleting an app

```bash
wasmkeep app delete --app acme/legacy --bucket s3://b/p
```

1. **The tombstone first**: `apps/<tenant>/<app>/deleted`, created with
   `If-None-Match: *`, holding who and when. From then, `deploy` refuses
   the app, a node refuses to start serving it, and a running node that
   sees it at its next version check (3 s) stops taking events for it,
   closes its sockets with 1001 and stops its alarms. (Amendment of
   2026-11-19: the tombstone is also read every 3 s while a node backs
   off from failed deploy checks, a backoff that reaches 5 minutes.) No node brings
   the app back: actors are never acquired under an app with a tombstone.
2. **Then the data**, once no live node of the app heartbeats (the
   command waits, or refuses; `--force` after `cluster fence`): every key
   under `state/<tenant>/<app>/` and `apps/<tenant>/<app>/` except the
   tombstone, so the history, the ownership records, the alarm index,
   the requests, every deployed version (the deploy history and the
   components) and the sealed **secrets** with them. Keys held outside
   the bucket (the secrets key) are the operator's to destroy.
3. **The tombstone stays.** A node of an older version ignores it, so
   the command refuses while a live node of the app runs a version from
   before this section. Re-using the name is `deploy --app acme/legacy
   --recreate`, which removes the tombstone only once nothing else is
   left under the two prefixes.

*Note, 2026-11-14, as built.*

- **A node stops being live.** A node that sees the tombstone stops as a
  clean stop does, with 1001 instead of 1012 and no hand-over: its actors
  finish their queued events and are released, then its node lease is
  released, so `app delete` sees it gone. It then removes its local files
  of the app (`<data_dir>/state/<t>/<a>/`), and `serve` exits with an
  error. A node refusing to start on a tombstone removes them too.
- **The start race, and lapses.** A node following its app acquires no
  actor until a check for the tombstone, sent while its lease was valid,
  found none: from the moment its cluster is built, and again after
  every lapse of its lease (a node paused or cut off). Either the node's
  lease was written before the command read the live nodes (the command
  waits for it), or its check came after the tombstone (it stops). The
  check after a lapse also compares the `recreated` marker below: a node
  that was away through a delete and a `--recreate` stops.
- **How a node opens** (amendment of 2026-12-29). The same few steps at a
  start and after every lapse, and nothing else opens a node:
  1. *Closed.* Wait until the lease is valid, and note its epoch.
  2. *Read*, under that lease: the check above, and `current` beside it.
     `current` has 2 s after the check's answer and no more: a bucket
     that says nothing of it does not hold a start back, and the regular
     check finds the deploy a period later.
  3. The app is not this node's: it stops. The check failed: again from 1
     after a second.
  4. `current` names a deploy later than the node runs, which it did not
     try since step 1 was first reached: it takes it, after the same wait
     for the secrets as any deploy (2 s at most), then again from 1. The
     build takes a while, so a still later deploy is seen and taken in
     turn. Each deploy is tried once: one that cannot be built is left to
     the regular check with its backoff, and the node serves the one it
     has.
  5. Else it *opens, for the epoch noted in 1*. If that lease is over by
     now, nothing opens and it goes to 1: no check that began under one
     lease opens a node under the next. A lapse closes the node by itself,
     since the gate names its epoch.
- **Fencing.** Before it removes anything (and after every round), the
  command fences each node lease of the app still written live, as
  `cluster fence` does: a node past its horizon but not stopped (paused,
  cut off) can then never renew, and never acts again.
- **Late writes.** The command lists and deletes until a listing comes
  back empty at least 40 s (a bucket client's wait for a write, 30 s,
  plus a lease's ttl) after the tombstone and after any node of the app
  last wrote its heartbeat; it also waits for any node that turned live
  meanwhile and refuses one without `ends` that started. `--recreate` is
  refused within that same window. A deploy re-reads the tombstone after
  its switch, and `secrets`, `actor move` and `actor delete` after their
  write (the two requests are taken back): each reports the app deleted
  meanwhile, and what they wrote goes when `app delete` runs again.
- **Local files after `--recreate`.** A node down throughout a delete
  keeps its local databases, and an actor with no history in the bucket
  takes its local file as its first snapshot. `--recreate` leaves
  `apps/<t>/<a>/recreated` (the tombstone's body); a node whose local
  copy of it differs removes its local files of the app before it serves.
- **Refusals.** Besides deploys and node starts, rollbacks, `secrets`
  writes, `actor move` and `actor delete` refuse an app with a tombstone.
  The command refuses the implicit app `default/default`, whose nodes do
  not follow deploys. `--force` removes the data while nodes still look
  live (after `cluster fence`) and beside nodes without `ends`.
- **Waiting.** The command waits up to `--wait SECS` (60) for the live
  nodes, then stops with the tombstone written and nothing removed; run
  again, it resumes (an existing tombstone is not an error).
- Tested end to end in `tests/cluster/app_delete.rs` (nodes stop, sockets
  1001, both prefixes removed, refusals, `--recreate`, a node that kept
  files from before the delete) and by the command line's tests.

## Alternatives

- **An inside call from the command line to the owner.** It would need
  node credentials or a front door for operators, which the CLI does not
  have (ADR 0011 keeps node calls to nodes), and it would have to find
  the owner and handle its death itself. Rejected.
- **A flag on `delete-self` that holds the event's answer until the end
  of the event.** The answer goes out when the guest sets it, and a held
  response would have to buffer a body the guest may still be
  streaming. Rejected for a call that returns once the delete is in the
  bucket, as `exec-durable` does.
- **A delete marker object** read by the existence check and by restores.
  It would make `existing` treat a deleted actor as absent (ADR 0010), but
  it is a second source of truth beside the history and changes
  replication. Left open.
- **Removing every history object** of a deleted actor. A late upload
  from an earlier holder would then be the head, and the first ownership
  record of a new actor there would start from generation 1 again (ADR
  0020, section 6). Rejected.
- **A request that never expires.** A request for a class nobody serves
  would wait forever and fire whenever such a node starts. One hour
  bounds that; an operator who needs longer writes it again.
- **Expiry by the last history write.** An actor that is only read would
  expire while used. The ownership record's release is written for every
  actor that hibernates, so it counts reads too.

## Consequences

- One more LIST per node per heartbeat period (`deletes/` beside
  `moves/`).
- A delete costs an acquire and a restore of the actor if nobody holds
  it: a large actor is downloaded once to be deleted.
- An operator delete or a durable delete that reports done is in the
  bucket; neither can be undone except from a bucket that keeps old
  versions ([backup and restore](../operate/backup-and-restore.md)).
- `existing` still finds a deleted actor in a cluster (ADR 0010).

## Tests

- **`sim/`**: `madsim_replication` runs owners that delete the actor
  (the reset, the snapshot at it and the erase), by the owner or by a node
  that acquires the actor only to delete it, among takeovers, restores
  and releases, and parked holds woken by their node while another tries
  to acquire for the delete:
  - `deletes_never_bring_data_back` (invariants: every acknowledged write
    is restored unless an acknowledged-or-landed delete after it on the
    chain removed it; nothing a delete removed and that was acknowledged
    before it is restored; the delete itself is kept);
  - `deletes_with_collection_never_bring_data_back` (the same, with
    collection after every snapshot);
  - `a_delete_acked_after_its_hold_ended_can_bring_data_back` and
    `erasing_before_the_delete_is_acked_loses_writes` (unsafe variants
    that must be caught).
  Nodes that restore a delete also acknowledge it as found carried out,
  after the fence. Acknowledging it on the read alone needs an
  interleaving the model does not reach within 20,000 seeds, so the unit
  test above scripts it instead.
- **Cluster** (`tests/cluster/deletes.rs`, plain and TLS): an operator
  delete of a resident actor (done only once recorded, the history erased
  to the reset and its snapshot), of a hibernated one, and of one whose
  owner node lost the bucket for good; an alarm cleared and never fired;
  a request whose key cannot be deleted is not carried out twice (data
  written after it stays, across a restore, and a socket opened to the new
  actor stays open); a mistyped name creates
  nothing; a durable delete answered only once the reset is in the bucket
  (the node cut off right after the answer, another node restores it
  empty), an error with the data kept when the upload fails, and storage
  refused after it in the same event. `tests/cluster/websockets.rs`: a
  parked room's sockets closed with 1000. `tests/alarms.rs`: the durable
  delete on a single node, and its retry after the files could not be
  removed.
- **Unit**: `replication::a_delete_read_back_is_the_state_only_once_the_reader_uploads`
  (why the fence), the marker's comparison (`carried_out`), the request
  and outcome keys.
- **CLI**: parsing, the existence check, the key, the wait and its exit
  codes.

## Plan

| Slice | Size |
| --- | --- |
| This record; the WIT function, host, Rust and TypeScript SDKs | M |
| One delete routine; the durable delete | M |
| `deletes/` keys, the pass and the job; `actor delete` | M |
| Sim cases, cluster and CLI tests, adversarial review | M |
| Idle expiry (section 4) | M |
| `app delete` (section 5) | M |

## Note of 2026-11-14: fewer listings

[ADR 0014](0014-draining-a-node-and-moving-an-actor.md),
[0020](0020-one-lease-per-node.md) and [0009](0009-alarms-in-a-cluster.md)
were amended the same day so that a node at rest lists the bucket about
fourteen times less. What that changes here:

- **Delete requests** are intents: nodes list `deletes/` with the drains
  and moves when `control/changed` changes, or every 60 s.
  `actor delete` writes the marker after its request (after the check
  that takes it back if the app was deleted meanwhile), so a node starts
  on it within a period, as before; a request written by a CLI that does
  not (none exists: `actor delete` is new in this version), or whose
  marker write failed, within 60 s, which can outlast the default
  `--wait` of 60 s (the command then says the request stays, and it is
  still carried out). The node that ends a request (its outcome written, the key
  deleted) writes the marker and keeps the request out of its own copy
  until the request expires, so other nodes stop acting on it within a
  period. A node that still acts on a copy finds the request carried out
  by the marker in the database (section 3), as with a request read
  twice before.
- **`app delete`** reads `nodes/` itself (`all_heartbeats`, a listing),
  as a CLI does, at every step: the nodes' own cadence does not touch it.
  Its 40 s window (`LATE_WRITES`) counts from the app's nodes' last
  heartbeat writes and from the fences it writes itself, both read from
  that listing. Nodes stop on the tombstone they read with each deploy
  check (3 s), not through `nodes/` or `control/`; a stopped node's
  `released` lease is seen by its peers at their next read of the nodes
  they know, within a period, as before. `app delete` therefore writes no
  `control/changed`: the moves and delete requests it removes belong to
  an app whose nodes have stopped, and no other app's node reads them.
- **The collecting node** of idle expiry is the lowest id among the live
  peers this node knows. A node that just started is known to its peers
  within a period through its hello (within 30 s without one, as from a
  node of 0.4.1, which does not collect). Until then two nodes may both
  run a pass, as when views disagree, which the conditional acquire makes
  safe (section 4).

## Stable operator handles

Actor delete prints its request ID before waiting; `--resume ID` never files
another request. The owner checks for a later operator-restore marker, or a
`replaced` delete label whose reset bucket time is at or after the request,
after checking whether that delete was already carried out. Such pending
requests end `superseded`, preserving the replacement actor.

Outcomes remain adjacent to requests without being consumed by readers and
expire after the request TTL. After expiry an ID is unknown and nothing is
filed. App delete resumes match the existing tombstone ID. A 0.5.0 CLI reports
a superseded delete as dropped (fails closed); a 0.5.0 node neither recognises
nor expires `.superseded`. Bindings and durable receipts move to 0.6.0.
See [operation recovery](../operate/cluster-operations.md#resuming-an-interrupted-delete-or-restore).

## Amendment of 2026-12-12: what stays, and for how long

[ADR 0054](0054-ownership-records-that-are-removed.md), from `0.15`
(section 1, "What stays"): the reset segment, its snapshot and the
ownership record of a deleted actor stay until their removal,
`ended_record_age` (a day by default) after the record's last write,
not for good. The release of a delete's hold writes the actor's entry in
the ended index, and idle expiry removes a deleted actor it visits once
its record is that old, and takes no actor with an entry.

## Amendment of 2026-12-18: one change marker per app (0.17)

Option 3 of [ADR 0056](0056-storage-efficiency.md), as built. Section 5 says a running node "sees [the tombstone] at its next version
check (3 s)". From the app's upgrade floor 0.17 that check is made on a
change marker. Every writer of one of the six keys that say whether and
what a node serves (`current`, the tombstone `deleted`, a whole-app
restore's fence `restoring`, `recreated`, `restored`, `secrets/current`)
then rewrites `apps/<tenant>/<app>/changed` with a new body, and the
command fails if that write fails, once its other checks ran (its object
stays). A resumed `app delete` and a `secrets` command run again write
the marker; a deploy run again writes none when nothing changed, and a
rollback must not be run again (it would go one more version back): their
nodes see the version within the minute. A whole-app restore fails on it
only while its fence stands; after the fence is removed it warns. The
marker stays with the tombstone (`app delete` removes every other key),
and `cluster upgrade finalize` writes it for each app it raises to 0.17,
so a node never reads "absent" both before and after a change. A node reads the marker every period, and the six keys only
when its body differs from the one read before its last read of them, at
its start and after every lapse of its lease (the check of section 5,
unchanged), on a wake-up, at its first period once the floor is 0.17, and
every minute whatever the marker says. A writer writes its key, then the
marker; a node reads the marker, then the keys: a node that read the new
marker reads the key written before it, and one that read the old one
reads the marker again a period later.

- **What stays as it was.** No acquisition before a check of the
  tombstone made under a valid lease (the start race and lapses, section
  5): those checks read the keys whatever the marker says. `app delete`
  removes nothing while a node of the app is live, and fences every
  lease it then finds: its safety never rested on the period at which a
  running node reads the tombstone, only its `--wait` did. That wait
  counts from the marker's write, made right after the tombstone (also on
  a resumed run), so the nodes still stop within a period or two of it.
- **A format with a floor.** A CLI of 0.16 writes no marker. Nodes rely
  on it only once the app's upgrade floor is 0.17 (`wasmkeep cluster
  upgrade finalize`). The floor refuses most writers older than 0.17
  (ADR 0043, sections 3 and 5). The upgrade page lists the
  [exceptions](https://github.com/WasmKeep/wasmkeep/blob/v0.26.1/docs/deploy/upgrading-to-0.17.md#one-change-marker-per-app-fewer-reads-at-rest-after-the-finalize).
  Until the finalize, nodes read the six keys every period, so a 0.16
  CLI's delete is seen within a period during the roll.
  A node reads the floor every minute until it finds 0.17, then reads
  the keys once more at its next period. A request of a 0.16 CLI sent
  before the finalize and landing after it is seen within the minute.
- **What a lost marker costs.** A marker that never landed (the command
  failed) delays what the key says by at most the minute; the simulation
  `sim/tests/madsim_change_marker.rs` checks every write is seen within
  a period of the next marker that landed, within a period of the
  minute in any case, and within a period below the floor (a period more
  for each full read that failed meanwhile), and that each broken rule
  (among them a marker removed with the app's keys) breaks the bound it
  should.
- **The secrets follower** reads `secrets/current` after each read of
  the keys by the deploy follower, and every period while that follower
  has not read the marker for two periods (held up in a long compile).
- **The restore fence** (ADR 0033): its quiet wait counts on the app's
  node leases, which it fences, never on running nodes reading the fence,
  so it is unchanged. A node reads the fence at its start as before.
- **Why.** Four or five of the six keys are absent at rest, so most of
  those reads were answered "not found": about 2 GET/s per app and node at
  the default period, against 0.33 for the marker and 0.1 for the six read
  once a minute.

## Amendment of 2026-12-24: a request is read again before it deletes

A node acts on its copy of the requests. The marker in the database (section
3) keeps a request from being carried out twice, but not every request leaves
one: `.absent` writes nothing, and a deleted actor's marker goes with its
record ([ADR 0054](0054-ownership-records-that-are-removed.md)). So two nodes
could list a request for an actor just removed: one answered "no such actor:
nothing was deleted", a client created the actor again, and the other node,
later in its pass, deleted it with the writes it had acknowledged.

So the delete job lists the request's folder under the hold it deletes with,
before it closes a socket or writes the reset:

- **Ended** (an outcome beside it, or its key gone: carried out, absent,
  superseded, expired, or taken back by the command): nothing is deleted.
- **No answer** within one heartbeat read attempt, the bound of the listing
  that found the request: nothing is deleted, and the next pass asks again,
  until the request expires. A request found carried out is still fenced and
  ended without that answer, as before: it deletes nothing.
- **Pending**: it stays so until the reset. Only a node that holds the actor
  carries the request out; a node paused after the listing for longer than its
  lease has a reset that is never acknowledged.

**Cost:** one LIST for each operator delete.

**What is left.** `.absent` is decided without taking the actor, so that a
request for an actor that does not exist creates nothing. An actor created
while its request is still pending can therefore be deleted by one node while
another, slow, answers "nothing was deleted": the delete was asked for and is
allowed, the answer is wrong. No write made after that answer goes. The outcome
is given one heartbeat read attempt to land, not the client's minutes of
resends, and of two outcomes the command reads `.done` first. `.done` and
`.superseded` cannot be wrong late: both rest on marks in the bucket that any
later holder finds. And a node
of 0.18.3 or before does not look again: beside newer nodes, in a rolling
upgrade, it can still delete an actor created since the answer.

**Tests:** in `tests/cluster/deletes.rs`,
`a_request_ended_as_absent_never_deletes_the_actor_created_since` and
`a_request_that_cannot_be_read_again_waits`.

## Amendment of 2026-12-25: a folder that may be the only copy

A node removes its folder of an app (`<data-dir>/state/<tenant>/<app>`) when the bucket says
that the app was deleted, created again or restored (section "Local files after
`--recreate`"). That rests on the bucket having the data, or deciding about it. **An app
served without a cluster has it nowhere else**: `serve --project`, a component or `--actor`
alone, `--app` without `--node-id`. A cluster start over such a folder removed it when the
bucket had one of those markers under the same name. Without a marker it left the actors'
files behind (they are in the bucket or on the disk, never both), and took an actor nobody
had used yet for a new one once its ended record was removed, or on another node.

**Decision: a start with a cluster refuses such a folder** before it reads, writes or removes
anything there, and names it. Moving the data into a bucket would be a command of its own.

- **How it is known.** Each start leaves one word in the folder (`.served`): with a cluster,
  a deployed version alone, alone, or alone after a cluster. The last start decides, since what
  was written without a cluster is only there. After a cluster the refusal gives other advice:
  the bucket has all but that, so the folder is moved away and the node restores. A folder with no actor's database or file in it is free for any
  start.
- **Without the word** (before 0.19) the folder is judged by what only a cluster's node leaves:
  the spool of its files, made at every start, a database's `.replica`, or a copy that a
  restore set aside. With one of them the node goes on as before, also one that ran alone once
  and joined later. With none, the data counts as the only copy. A wrong guess then costs a refused start, and not the data.
- **Nothing is removed from a folder served alone**, whatever a bucket says. A deployed version
  served alone is the exception: its app's own delete, `--recreate` or restore still
  removes its folder, but not data that was there before it.
- **A removal is one rename**, to `.removing.<app>` beside the folder, then the files. One cut
  short in the middle of the files would leave data without the word, the spool or a
  `.replica`, and the next start would take it for the only copy. What a removal left goes at
  the next start of that app there, under its lock.
- **One process.** A start without a cluster takes the lock on the folder too (ADR 0020,
  amendment of 2026-12-24), so a cluster start tried by hand beside it is refused.

**What is left.** A server that got its bucket with 0.18 or before cannot be told from one that
always had it: actors it has not used since are still only on its disk, as they were. And
0.18 does not write the word: a folder served alone on 0.19, then with a cluster on 0.18, is
refused when 0.19 comes back.

**Tests:** `tests/cluster/data_home.rs` for both sides; with the binary and a bucket,
`a_bucket_takes_no_data_that_a_project_left` in `crates/wasmkeep-cli/tests/serve_project.rs`.

## Amendment of 2026-12-29: an app delete beside a recreate, and whose clock

`app delete` reads the tombstone, lists the app's keys and deletes them, and a delete takes no
condition. Between the look and the last delete, the app could be created again: by a
`deploy --recreate` at the same moment, or, if the command stood still (a laptop that sleeps),
after a second `app delete` had finished the work. The first command then deleted objects of
the new app, and its `recreated` marker.

- **A round of deletes.** The command lists as before. Then, for what it listed, in rounds: it
  writes a mark, `probe/delete/<tenant>/<app>`, anew, waits a moment, reads the tombstone, which
  must be the one it began with, and sends deletes for at most 20 s from before the mark's write.
  The mark is a key of its own, not the app's change marker: `--recreate` writes that one itself
  when it draws a new data key for an encrypted app, and would take its own write for a delete
  at work. The mark stays, one small object for each name that was deleted. The 20 s
  are counted on a clock that goes on while the machine sleeps, asked right before each request;
  the requests go through a client that sends none twice, and one without an answer by then is
  given up. Three rounds in a row without one delete answered end the command.
- **`--recreate` waits for the mark.** It is ready 41 s after the latest of the tombstone,
  the app's stored heartbeats and now this mark, by the bucket's clock, and it reads the
  mark once more right before its one delete of the tombstone: moved, it stops, and the app is
  still deleted. So a round that began before that last look is over before the tombstone goes,
  and one that begins after it finds the tombstone gone.
- **`recreated` stays.** A delete leaves it, as the tombstone and the change marker; the next
  `--recreate` writes over it. An app that holds nothing else counts as empty.

**What is left.** A command that stands still between its look at the clock and the one
request after it, or a `--recreate` that does between its last look at the mark and its
delete, for longer than the moment the other waits. A request that reaches the bucket long
after it was sent. And a `--recreate` of 0.25 or earlier, which does not wait for the mark:
beside it only the 20 s hold. Closing these needs deletes that take a condition, which not
every bucket has, or a lock that both commands hold.

**Whose clock.** A command that asks which nodes are live, or how old an object is, takes "now"
from the bucket: the date of an object that it writes under `probe/clock/` and removes
(`ObjectStoreBucket::clock_ms`). The clock of the operator's machine decided before, and one
that ran ahead by 10 s made every node pass for stopped. Without a usable date the command
stops. Commands that only read (`cluster status`, `diagnose`) and the nodes themselves go by
their own clock. `backup restore` writes no probe: from 0.26.1 it takes the bucket's "now" from
the date of the lock that it writes before anything else, for its waits and for which nodes are
live. Its first look, before the lock, goes by the machine's clock and is repeated after it.
The heartbeat's own date is still the node's: only "now" changed.

**Tests:** `a_delete_leaves_alone_an_app_created_again_before_its_listing` and
`a_recreate_waits_for_a_delete_that_is_at_work` in `tests/cluster/app_delete.rs`;
`a_delete_that_stood_still_sends_nothing_after_its_round` and `a_commands_now_is_the_buckets` in
`apps/tests.rs`; `the_nodes_beside_a_seal_are_live_by_the_buckets_clock` in the state keys' tests;
`backup/tests/restore_clock.rs` for a restore.
