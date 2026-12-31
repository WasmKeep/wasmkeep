# 0068. Which history is an actor's

- Status: proposed, 2026-12-29. **Built,** behind the gate of section 6, which no app passes before 0.28. There is a model of
  it, `sim/tests/support/settled.rs` (run by `sim/tests/madsim_gated.rs`), and two of its premises are pinned on nodes
  (`tests/cluster/witness_stamp.rs`).
- Follows: [ADR 0007](0007-replication-protocol.md), [ADR 0012](0012-bucket-garbage-collection.md),
  [ADR 0035](0035-a-recorded-head-on-hand-over.md) (the recorded head), [ADR 0043](0043-rolling-upgrades.md) (floors and
  gates), [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md) (witnesses, `accept-loss`),
  [ADR 0067](0067-answers-held-until-their-write-is-durable.md) (its G7 and G8)
- Would amend, if accepted: ADR 0035 (every app has the recorded head; what a stamp means; what leaves an object out),
  ADR 0046 (`accept-loss` keeps the bucket's head) and ADR 0007 (what a restore reads).

## Context

A node that dies with an upload under way leaves an object that can land later. Nothing bounds how much later: the
client gives the request up, a proxy may still deliver it. Four faults come from that one fact.

1. **A read is taken back.** Two holds in a row die with an upload under way, the second built without the first. The
   first lands, a third hold restores it and answers a read. The second lands: it is of a later hold, so the next restore
   takes it. No acknowledged write is lost, but somebody was told. Shown on nodes.
2. **An actor that no node opens.** In an app whose records carry the head, the third hold records what it restored
   with its own stamp. After the second upload lands, every node refuses: the recorded head is not visible. Shown on nodes.
3. **A late reset hides a first snapshot.** The planner takes any segment before every snapshot.
4. **Tools read another branch.** Backup, export, `actor restore --txid`, history and feed plan from the listing alone,
   and the witness tail's resolution takes the listing's head as the position to reach.

A row written by the hold above what it restored (tried first) repairs the first only, costs an upload on most wakes, and
breaks in six other orders. Leaving the late object out after a failed proof (tried second) repairs the second only.

## Decision

**1. One decision, in `wasmkeep-cluster`, for everybody.** Given the listing and the ownership record as read (or
none), it answers which objects count, where the history ends, and how far that is proven.

- *Which objects count.* The record says "head `H`, stamp `S`": hold `S` took `H` as the actor's history. An object of a
  hold below `S` that is not on the chain to `H`, and that no segment of `S` or of a later hold goes on from, over any
  number of steps, is on a branch nobody built on. It is left out before anything is planned, counted as left out. If the
  chain to `H` is not all listed, nothing is left out, and the proof of ADR 0035 decides as today.
  The second condition is for what was there before the gate opened. A hold that does not go by the record can take a late
  upload that goes on from `H`, write on it, be acknowledged, and die: the stamp stays `S`. Without that condition the
  upload would be left out, the acknowledged write would have no parent, and no node would open the actor. It brings back
  nothing that nobody was served: such a segment exists only because a hold that acquired after the stamp restored
  something and wrote on it. Who goes by the record plans after leaving out, and never goes on from what was left out.
- *Where it ends.* The planner is not changed: the segment under a snapshot is kept, as ADR 0012 says.
- *How far it is proven.* See 2 for a hold and 5 for a reader. There is no third test, and no clock in either.

**2. Settled, for a hold `h` that has just acquired:** the end was written by hold `h - 1`, or the record's stamp is
`h - 1` and names this end. An actor that never had a record is settled when its history is empty. Nothing else is.

**3. Otherwise the hold anchors.** It writes its record once more, "head `E`, stamp `h`", before the component is
instantiated, start functions included. It is the conditional write that names a witness today, and the stored form is
ADR 0035's. Nothing is added to the history. The anchor goes on naming the witness that the hold's record names, if any:
a write acknowledged there after it must be found by the next hold (ADR 0046). A tenure anchors once, and its bytes are
new by the stamp. One that names nobody is not the "no witness" that a tenure may write once: that stays allowed when its
head is another.

- If it fails before any guest code ran, the event is **not run**, and the actor is released. This is the only "not
  run" of a failed answer; once guest code ran in the hold, a failed answer is "unknown" (ADR 0067, G7).
- **A landed anchor is never taken back.** A release that finds its own attempt landed writes that stamp, not the one
  it inherited; a hold whose write was confirmed checks its cell and its lease again before it activates.

**4. Who else writes the stamp.**

- *A release* after the hold activated stamps its own generation on the head it verified. A hold that ends before it
  activated keeps the head and stamp it found, but for four, which stamp what they verified:
  - one whose own object the bucket confirmed: the delete of an idle expiry;
  - one that brought a witness's tail to the bucket. Its record lets go of the tail, so it names a head that reaches it;
  - one that found the stamp of the hold just before it on this very end: a look of the idle expiry;
  - one that took a sleeping actor for this alone (5, "what stays provisional"), if no witness has a part of its history.
    As an anchor, it says so after its own acquisition and restore, and what lands later is left out.

  None of the four does so with an object of its own whose outcome is not known, since that object could land above what
  the next hold tells, nor once its node's lease is over. Then the head and stamp stay as they were found. But one that
  brought a tail to the bucket, and verified it there, still names that end, by the stamp of the hold that wrote it, and
  lets go of the tail: the next hold is not settled by such a stamp, and nobody waits for a witness whose writes are in the
  bucket. Nothing of the chain that was found is deleted before the hold's own object is confirmed.
- *A release with writes on its witness* names the last one acknowledged, which the bucket may not have. So a witness that
  lost its disk and says "nothing" is noticed: no restore reaches that head. Beside the tail the record then has one
  optional line, behind the gate of 6: `in-bucket <head>`, the last head that the bucket confirmed to this hold, or the
  one it began from. Everybody who writes the record carries it with the tail, and it goes with it.
- *The idle pass* keeps what it finds. It writes its own generation only if the stamp is of the hold just before it
  and still names the end by the pass's own listing, and never on a record whose tail is not resolved.
- *`accept-loss`* gives up what the witness alone had. It always lists. The head and stamp stay if the bucket has that
  head, by 1; else the head of `in-bucket` takes its place, by the same stamp, if the bucket has that one, so that what this
  stamp left out stays out; else the head is unknown, and the next hold anchors. The record then says `loss-accepted <generation>`, one
  optional line behind the gate of 6: whose writes were given up. Everybody who writes the record carries it, until the
  next accepted loss replaces it. Nothing is decided by it: it is what a witness that comes back can be told.

**5. A reader is certified by the record, or provisional.** It reads the record, lists, and reads the record again.
Certified: the record did not change, and its stamp names the end, or the end was written by the record's own
generation. Everything else is provisional, also with no record or one that cannot be read, and is shown as such; but for
one case of no record, below.

- Whatever keeps or writes back refuses a provisional history: backup's normal restore (a run marks each actor), `actor
  restore`. Looking is allowed: export, sql, history, inspect, feed and verify print the standing. An operator can say
  `--accept-provisional` to either restore from an archive. The refusal says how many actors of how many, names them, and
  says what the flag means.
- **An undo is not refused, whatever is marked in it.** Its run is listed after the restore's fence is confirmed and every
  lease of the app is over. Nobody can tell anything from then on, and what was told before was acknowledged or came from
  the bucket: it is in the listing, read by the decision. That holds for the app as a whole: one actor taken out of such
  a run (`actor restore --from`) goes into an app that ran on, and asks for the flag as from any other run.
- **A run made by an older command certifies nothing.** It has the floor of the app and who wrote it. If the floor is at
  this release and the command was below it, or does not say, each actor of the app counts as provisional: it was copied
  by the listing alone. The other way round, an older command restores nothing into an app at this floor, nor a run that
  carries it.
- **Not to know is not provisional.** If a run cannot tell whether an app goes by its records, it is not completed. Else
  one failed read would write format 4 for an app that never went by them, and lock the older commands out.
- **A restore of a whole app writes the record of each actor** before the fence goes, if the app goes by its records:
  nobody holds it, its head is what was restored, and both its generation and its stamp are the app's new generation floor.
  That is above every hold of before, so a late upload of one of them is left out, and just below the first hold after,
  which is settled. The write is only-if-absent and gives the same bytes on a resume, since the floor is in the journal; the
  old records went with the state. Idle expiry counts from the restore.
- **An app restored by an older version has no such records.** An actor without one is certified if everything listed is of
  a generation that the restore brought back (`restored-to`), and that marker is the same before and after the listing. No
  hold has read the actor since the restore: each writes a record first. So nothing was told that a backup could contradict.
  This is weaker than a stamp: after a restore in place, everything from before it is of such a generation, so a write of
  an old holder that landed after the restore's quiet wait would be certified too. The restore itself stands on that wait,
  and the first hold would take the same. Where the restore wrote records, their stamp leaves it out.
- **What stays provisional.** An actor whose hold wrote and died, taken over by one that only read: that one is settled by
  2 and writes no record, so the actor is provisional until it writes or releases, or, if that one dies too, until the next
  wake. And in an older app each actor whose last hold only read, until it is woken once. A nightly run would carry some for months, and the flag be
  typed without a thought. So one node of the app goes over its records every half hour. It takes each actor that sleeps
  and is provisional as an event would, from a node that is gone too, and restores it; the release says that this is its
  history. It is one actor at a time, beside the serving, and stops where the node's lease is in doubt. An actor whose
  record points at a witness it leaves alone and counts, and one that a live node has. It does not find an actor with a
  long name, of which the key has only a hash, nor one without a record: their next wake stamps them. A round reads at
  most 20,000 records, lists the history of at most 1,000 and takes at most 500 actors, and the next one goes on after it. An
  actor that was taken and whose restore failed is left for a day.
- **Certified is not complete.** A record with a tail can name writes that its witness alone has. The history that the
  bucket has is that actor's all the same, and a refusal would come just when a node is down. So nothing is refused, and
  it is said: a run counts these actors apart (`on_witness`), and each has the witness's node in its entry; `create`
  names them, and the commands that verify or restore the run say it again. One is counted unless the record's head is
  complete and the end reaches it. After `accept-loss` there is no tail, so it is not.
- **A run keeps by which record each actor was read** (its head and stamp), and whether that was certain. An archive of
  `--history all` keeps the objects that were left out too, and whoever reads it asks the same decision. That is format 4
  of a run, written only when an app in it goes by its records. `create` looks at each provisional actor once more before
  it copies the app's files, since a file may not be older than the row that names it. It says how many are left, and ends
  with 0.
- `actor restore` of the live history names its source by its chain's end and checksum, not by a transaction number: the
  generation and number of the last transaction read, and the checksum of the database after it. The serving hold checks
  that this transaction is on its own chain, back from its own head, before it closes or replaces anything, and once more
  if another hold goes on with the request. A request that does not name it is refused once the app goes by its records;
  an archive's history is its own, and is not asked. A request that waits until collection took the transaction is
  refused too. The request is a form of its own (`wasmkeep-restore 5`), behind the gate of 6.

**6. One gate.** The planner's filter, the anchor, the stamps of 4 and the reader's test turn on together, per app:
its upgrade floor is at this release **and** every live node of it has said that it can, as for witnesses. Until then
all of it is the released behaviour. To wait until each node has said so keeps every actor reachable, since a node that
writes no head serves no record that has one; what was told does not depend on it (the model, below).

A node uses what it read of the gate for 10 s, and an "open" for one heartbeat horizon at most (10 s with the defaults),
both from the moment before the first request of the read. The acquisition of an actor has it read, if the last answer is
near its end, and does not wait: the read runs beside the read and the write of the actor's record, and the restore waits
for what is left of it. A listing that fails or is not complete is no answer.

The floor and the nodes are read at different times, and one order is safe: the nodes are listed after an answer that
showed the floor at this release. A node below the floor that serves wrote its lease, read the floor once more, and found
it lower. So its lease was there before the floor was written, and a listing sent after the floor was seen shows it. In the
other order it can come between the two and be missed. Once the floor was seen it is read again beside the listing: that
costs no order, and shuts the gate should the floor be lower again. No command lowers it under a node that serves the app. A node at this release that does not
say the word yet can come at any time. It shuts the gate for the others once their answer is over, at most one horizon
later.

The scheduled listing of the nodes does not give the answer: it is made every 30 s, three horizons apart.

A hold in the time of an answer could take "shut" for an answer after the gate opened,
and go on from what a restore, an accepted loss or an anchor has just left out. So before it restores, a hold reads the
gate again if it knows it as shut and its record can be of an open one: it has `in-bucket` or `loss-accepted`, or its stamp
is of a later hold than its head. Without an answer the event is not run. While an app is not finalized at this release that
is one more read of its upgrade floor, which a wake after a hold that wrote nothing waits for.

**7. Every app has the recorded head.** A new app is born with it: whoever gives it an upgrade floor at this release or
later, its first deploy or its first node, writes the setting before that floor. So does a restore of a whole app to such a floor, before
its state is exposed, and a run says in its format that it needs it, so an older `backup restore` refuses the run. An
older app is switched while it runs, by `app format --enable`:

- The app's upgrade floor is at this release first, so no older node starts, and no live node is older.
- The setting is published, and the nodes are told (`control/changed`). Each reads the setting again and writes records
  with a head from then on. One that missed it finds out at the first record with a head that it meets, and at its next
  lease.
- What a node took before has a record without a head. The node lets go of it: it closes the actor's sockets as before a
  move, and releases it in its own queue, behind the events that waited. Whoever asks for it next takes it with the head.
  It does not hibernate it: that takes a snapshot to the bucket first and gives way to each event that comes, so an actor
  written several times a second is never through. Each actor is let go on its own; one in a long event delays the node's
  word, since that event's writes are not in the bucket yet, and no other actor.
- A node does not say `history-by-record` while it knows the setting as not enabled or has such a hold, one that it is
  just taking, a parked one and a release that is tried again included. So the gate opens once each live node has
  followed; one that is lost counts until its lease is over. One that starts reads the setting before it takes anything.

A tool of 0.26 or older that reads a live bucket checks nothing there: it plans from the listing alone and can show or
copy a branch that the app left out. The upgrade page says so; tools are upgraded with the nodes.

## What it does not promise

- **Only what came from the bucket, or was acknowledged as durable, is never taken back.** An event that made no
  durable write is answered while its segment is on its way, in a strict class too (pinned on nodes). What it said can
  be gone at the next restore, as ever.
- A hold that did not go by the record can die with an upload on its way, after the stamp was written. If that lands
  before the next hold anchors, it is taken, though it was never acknowledged. A reader that was certified meanwhile saw
  an earlier state of the same history.
- An object that lands after its actor was removed and created again is under the rules of ADR 0054, as before.
- After an accepted loss the record has no head if the bucket has neither of the two that it named, or if it was written
  before the gate opened. An upload of an earlier hold that landed at any time before the next hold anchors is taken once.
  Nothing that had been left out comes back by that: a record from before the gate has no stamp that left anything out.
- Two readers are consistent with each other only when both are certified.

## What it costs

A hand-over after a clean release, with idle passes or looks of the idle expiry between or without: nothing. After a
hold that died having uploaded something of its own: nothing. After a hold that died or gave up without one: one
conditional write of the record, at the next wake, once. The pass over the sleeping actors reads each record once, and
lists the history where the record does not settle it. For each that it takes there are two writes of the record and what
a restore reads; a thousand of them take about an hour, once. While the bucket refuses history objects only, readers are
still served.

The gate of section 6 is read for an acquisition if the node's last answer is near its end: the app's floor and one LIST
of the nodes together, then a GET of each. On a node where actors wake seldom, most wakes send these. They wait for none
of them, since two requests one after the other fit beside the read and the write of the actor's record. Two cases do
wait: the first wake after the floor was raised, one request longer, and a record that can be of an open gate where the
node knows it as shut. A node at rest sends nothing for it.

## The order of the code

Each step is one commit with its test. The model's `decide`, `is_settled` and `certified` are taken over as they are.

| | Step | Its test | Must not break |
| --- | --- | --- | --- |
| 1 | The decision as a pure function; the model calls it | Unit tests; `madsim_gated` at 20,000 seeds | `plan_restore` and `prove` unchanged |
| 2 | The capability and the gate's row | A node below the floor, and one that passed its checks before the floor was written, keep the gate shut | The witness gate; the mixed-version test |
| 3 | Restore, tail resolution and the encrypted restore ask the decision | Fault 2 on nodes; an empty tail behind a late upload | The count of left-out objects; a lagging listing still ends in `503`; the two simulations of a collected segment under a snapshot |
| 4 | The anchor, and that it is never taken back | Fault 1 on nodes; a refused anchor is "not run" and the next node opens; a lost answer to a landed anchor | A record's bytes are never written twice in a tenure; the witness that the record names, and naming one; the golden traces (a clean hand-over writes no more) |
| 5 | Release and idle pass | A wake after an idle pass writes no record more; a pass after an unverified release keeps the stamp; each of the three releases of section 4, and each with an object whose outcome is not known | Idle collection's guards |
| 6 | `accept-loss` keeps a head that the bucket has, and its stamp, and marks the loss | Both killed, then a late upload of the hold in between; a head that only the witness had, with one left out before it; a witness that comes back empty is still refused; every writer carries both lines | A record converted from version 1 still says "unknown" |
| 7 | Readers and backup, and the records that a restore writes | A backup beside a hold that has listed and not anchored says "provisional"; a provisional run is refused by restore, an undo is not; a restore that is stopped and run again writes the same records; an archive of all history is read by the decision | Read-only credentials without `owners/` can still look; a run with the gate shut is as before |
| 8 | `actor restore --txid` binds its source | A source staged from the branch left out is refused by the node | `--if-head`; restores from an archive |
| 9 | Born with it, restored with it, switched while running; the idle pass proves and stamps every sleeping actor that is provisional | The switch under writes on three nodes, one killed mid-way; a pass that stamps beside a wake; the model of both first | A version 1 writer is still refused over a version 2 record |
| 10 | The docs: what saved means, hand-over, upgrade (a hold taken before the gate opened is not anchored, so a read can be taken back once more, as in 0.27), backup | The docs build | |

The gate of step 2 in the simulations (added 2026-12-30): `sim/tests/madsim_history_gate.rs` runs fault 1 on three nodes that each
read the gate at their own time, from an answer that can be 10 s old, so two nodes can differ while it opens. What a restore told by
the record is never lost there. A node that keeps a "shut" it read before the record's question is caught (1,105 of 20,000 seeds).
Before, the restores of the simulations answered the gate with a constant.

ADR 0067's gate, when it is built, opens to what was restored if 2 says settled, and waits for the anchor otherwise.

## The model

Five servers run the same steps: the released one, the row in the history, the late object left out after a failed
proof, an earlier draft of this record, and this one. Each written order is found in the server it was found in, and not
here. The earlier draft is kept because four orders break it: half an hour of silence taken as a proof, `accept-loss`
after a witness that held nothing, a backup beside a hold that has listed and not yet anchored, and a restore to a point
staged in that window. A landed anchor that is taken back is found with that fault put into this design.

On 20,000 drawn runs (holds that die with uploads under way or stop between their listing and their anchor, landings at
any time, idle passes, tools, `accept-loss`, a bucket that refuses writes) nothing told was taken back, the actor always
opened, and no tool kept another branch: 88,132 anchors for 459,541 answers, with one hold in four dying.

The switch of 7 and the idle pass that stamps have a model of their own over the same steps, on three nodes that each go by
what they last read of the setting and of the gate: they are killed, start again, one of them with the setting as it was
before, and passes stamp beside them. It found the order that the second condition of 1 is for. With that condition,
20,000 drawn runs lost nothing that a hold told by the record, nor an acknowledged write, and each actor opened. A server
without heads that writes over one, and a pass that proves a history before it takes the actor, are both found. A gate
that opens before each node has switched loses nothing.

Not in it: a real witness (only the position its resolution takes), batched uploads, encrypted apps, two holds at once.

## Alternatives

- **A row in the history.** The bucket would explain itself to a reader without the record. It costs an upload where
  this costs a record write, makes work for the idle pass, and still needs the record's rule for fault 2.
- **Waiting out late uploads.** There is no bound to wait for.
- **A planner that ends at a snapshot above a segment.** Not needed once a late reset is left out by its chain, and it
  would change what collection may delete.
- **Documenting it.** Enough for a read; not for backup and `actor restore --txid`, which can make the other branch the
  live one, nor for ADR 0067.

## Open

- Whether an encrypted app's own look and this decision become one pass over the listing.
