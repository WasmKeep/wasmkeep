# Hand-over: the recorded head

When an actor changes nodes, the new node restores it from the bucket. This page
says how it knows that it restored everything. Why it is built this way is in
[ADR 0035](../adr/0035-a-recorded-head-on-hand-over.md). Who may take an actor at
all is in [Node leases and ownership records](leases.md).

## The problem

An upload that succeeded need not be in the bucket's next listing. A listing that
is a few seconds behind can show a history that is complete, but old: no link is
missing, and every checksum is right. A node that activates the actor from it
writes on in a new generation. The writes that were acknowledged since are then
on a branch that nobody reads.

So the node that gives an actor up writes into the
[ownership record](leases.md#the-ownership-record) how far it had acknowledged:
the **recorded head**. The next node must prove that what it restored reaches
that point. Until then it serves nothing.

This protects a hand-over: a sleep, a move, a drain, a clean stop. After a crash
the record may say less than was acknowledged. WasmKeep then relies on the bucket
to list every upload that it answered, as
[the bucket's guarantees](../deploy/buckets.md) ask.

## Switching it on

A new app gets the setting at its first deploy or first node, and a restored
app at its whole-app restore, if the resulting floor is at least 0.28. An encrypted
app needs the setting too. Otherwise use
[`wasmkeep app format --enable`](../operate/upgrading.md#the-recorded-head-ownership-format).
Run no backup during this one-way switch. With every node stopped, wait 40 s after the last
lease write. On exit code 3 the switch is made. Repeat `--enable` to wait again.

The setting is the object `formats/<tenant>/<app>/recorded-head` with exactly this body:

```text
wasmkeep-recorded-head 1
```

No object means off. Any other body stops the app. Neither a deploy, nor
`app delete`, nor `deploy --recreate`, nor a restore changes this object.

A node reads the object once for each period in which its lease is valid without a
lapse, before the first acquisition. An
answer that comes after a lapse is not used. "On" is never replaced by "off".

A node that finds a record in version 2, in an app whose setting reads "off",
refuses the actor and reads the setting again. It never writes version 1 over
version 2.

In an app without the setting, records are in version 1 and carry no head. A
restore then has nothing to prove.

## The bytes

A released record in version 2:

```text
wasmkeep-owner 2
- -
42
head 41 187 09abcdef01234567
set-at 42
complete
idle-since -
```

| Line | Content |
| --- | --- |
| 1 to 3 | As in version 1: the format, the holder, the generation |
| 4 | `head <generation> <transaction> <checksum>`: an acknowledged position, with the database's checksum there (16 hex digits). `empty`: nothing was ever written. `unknown`: no position is recorded. |
| 5 | `set-at <generation>`: the generation of the hold that established this head. Taking the actor does not change it. `0` for `unknown`. |
| 6 | `complete`: the head covers all that was acknowledged; only on a released record. `lower-bound`: more may have been acknowledged. |
| 7 | `idle-since <milliseconds>`: since when the actor counts as idle, if that is earlier than the object's own date. Otherwise `-`. |

In an app that [goes by its ownership records](#which-history-is-the-actors), two more lines may follow, in this order:

- `in-bucket <generation> <transaction> <checksum>`, or `in-bucket empty`: how far the
  bucket has the head, where [a witness](witnesses.md#in-the-ownership-record) may have the
  rest. Only beside a tail, and never the head itself.
- `loss-accepted <generation>`, after [an accepted loss](witnesses.md#accepting-a-loss).

A record must have exactly these lines, in this form. For a known head, the head's
generation is at most `set-at`, and `set-at` is at most the record's generation. A
record that breaks a rule is unreadable, and the actor is refused. The decoder
also reads `complete-inherited`, which nothing writes.

Version 3 adds two lines for [the witness](witnesses.md#in-the-ownership-record).

`complete` is information. No rule relies on it: every head is a minimum that a
restore must reach.

## The order of steps

### While a node holds the actor

1. The hold starts with the head that it inherited. It has no head of its own yet.
2. When the restore is proven, the restored position becomes the hold's head.
3. Each upload that the bucket acknowledges moves the head on. This happens under
   one short lock, which also checks that the hold is still valid. A snapshot does
   not move it.

### When the hold ends

1. Under the same lock, the hold ends and its head is frozen. An acknowledgement
   either came before, and is in the head, or it is refused as too late. There is
   no moment in between.
2. The frozen head goes into a table in the process's memory, before the hold is
   gone.
3. The release is sent, with the frozen head, `set-at` the hold's generation, and
   `complete`.

A hold whose restore was never proven releases what it inherited, unchanged.

A release that has no answer is sent again with the same bytes on the same
condition ([Giving an actor up](leases.md#giving-an-actor-up)).

### When a node takes the actor

1. Read the record.
2. Look into the process's own table: this process may have held the actor before,
   and its release may still be on its way.
3. Of the two heads, take the one from the later hold. That is not always the
   larger position.
4. Write the record: the next generation, this head, and its `set-at` as it was.
5. List the history, choose the chain to restore, and prove the head (below).
6. Restore, and serve.

### The table in memory

It keeps the frozen head of each hold that ended here. An entry goes only:

- when a new acquisition of this process lands: the new hold has the head now, or
  the write proved that the record belongs to another life of the actor;
- when the release of its hold lands: the record carries the head;
- when the record names another holder at the entry's generation or above, or
  names nobody at a higher generation that this process never tried.

A record that is missing, or older than the entry, belongs to another life of the
actor (the app was deleted and created again), or the answer is old. The node
cannot tell which. It carries nothing of the entry, but keeps it until its write
lands: an old answer makes that write fail.

A crash of the process loses the table.

## Proving the head

The chain is what the restore will read: the newest snapshot, and the segments
after it. The head is proven if one of these holds:

1. **The head is on the chain.** The replay compares the checksum there. Another
   checksum is a conflict: the history is broken, and the actor is refused (`500`).
2. **Something on the chain has a generation above `set-at`.** A node uploads only
   after it has proven the head that it inherited. So whatever a later generation
   wrote was built on this head, even if the head's own object has been collected.
3. **The chain starts from a snapshot past the head, and listed segments lead from
   it back to the head.** Each segment names the one before it.
4. **The chain starts from a snapshot of exactly the generation in `set-at`, past
   the head, and the segment at that snapshot is listed.** The holder that recorded
   the head went on, and its own collection removed the head's object. One
   generation has one holder and writes one line, so what lies past the head was
   built on it. This is asked last.

A larger transaction number alone proves nothing. It may be an upload that landed
late, on another branch.

An `empty` or `unknown` head needs no proof.

**A local copy of the database** saves the download. It is used only if all of this is
true:

- The small file beside it says that it is at the head of the chain, nothing is pending
  in its log, and its content has the checksum that this file names. A copy that was
  changed outside WasmKeep fails here.
- If the head of the chain is the recorded head itself, the copy's checksum is also the
  one in the record. If it is another, the copy is set aside and the history is
  downloaded: the copy proves nothing against the bucket.
- If the recorded head is on the chain but below its end, the copy cannot prove it. The
  history is replayed.

When the head is proven by one of the ways 2 to 4, or needs no proof, there is no checksum
of the record to compare. The first condition is then enough.

**What this rests on:** a key of one generation names one content, and one actor is
never given the same generation twice. A bucket that replaces an object under an
existing key breaks this.

## Which history is the actor's

A node that dies can leave an upload on its way, and nothing says when it lands. By then another node may have restored the
actor without it, and answered a read. If the upload were taken later, that answer would have been wrong. So the record
decides what counts, not the listing alone. [ADR 0068](../adr/0068-which-history-is-an-actors.md)
has the reasons and the model that was searched for a counterexample.

An app **goes by its ownership records** if they carry a head, the app's
[upgrade floor](../operate/upgrading.md#versions-the-upgrade-floor-and-finalize) is at least 0.28, and every live node says
`history-by-record` in its heartbeat. A node withholds the word while it still holds an actor that it took before the app
[was switched](#switching-it-on). A node looks at this again after 10 s.

**What is left out.** The record says: hold `set-at` took `head` as the history. An object of an
earlier hold that is not on the chain to that head is not part of it, unless something that `set-at` or a later hold wrote goes on
from it. It is left out before a chain is chosen, stays in the bucket until a collection passes it, and is counted
(`wasmkeep_restore_late_objects_total`). If the chain to the head is not all listed, nothing is left out.

**Settled or not.** After its restore, a hold asks whether an earlier one can still have something on its way that would
change the end. The end is settled if the hold just before wrote it, or if the record's `set-at` is that hold and
names this end. Nothing is written then.

**The anchor.** If the end is not settled, the node writes the record once more before any code of the actor runs: this head,
with its own generation as `set-at`. What an earlier hold sent and lands later is then left out, by everybody. If this write
fails, the event is not run (`503`), and the actor is given up. An actor that was put to sleep cleanly needs no anchor. The usual
case is the first wake after a crash. A `peer-held` class has one more, in every app: a node that takes its own actor again
[without its witness](witnesses.md#when-the-owner-lives-and-the-witness-does-not), which may hold a write that was never
acknowledged.

**The tools ask the same.** Backup, restore, export, the change feed and `actor history` read the record before and after the listing,
leave the same objects out, and say whether an end is [certified or provisional](../operate/backup-and-restore.md#provisional-actors).
In the background, one node of each app stamps the sleeping actors that are provisional.

## When the head is not visible

The listing may only be behind. The node lists again: ten times at most, within
15 s. The pauses are 100, 200, 400, 800 ms, then 1.6 s, each up to a fifth longer.

- Found: the actor starts.
- Still not proven: the request is answered `503` with `Retry-After`. The record
  keeps the head.
- A link of the chain was missing in all ten listings: the history is reported as
  incomplete (`500`).

After a refusal the node waits 1, 2, 4, 8, 16, then 30 s before it tries this actor
again. Requests in between are answered `503` at once. A proven start ends this.

A refused actor does not count as used. The record keeps in `idle-since` when it
was really used last, so an idle limit still removes it in the end.

Nothing runs, and nothing is deleted, on a history that is not proven: no event,
alarm, delete, idle removal or snapshot.

## Restores and deletes

- **`actor restore`** starts the actor and proves its head first. Then it writes the
  old content as a new step on top. The record names the new position, never the
  old one.
- **A delete** proves the head first, then writes an empty state as a new step.
- **`backup restore` of a whole app** writes no ownership records. The first hold
  of each actor starts with no recorded head, above every generation restored.
- **`deploy --recreate`** starts new records in version 2, as the setting remains.

## Failure cases

`sim` means a simulation in `sim/tests/`. They also run with rules left out, and
must then find a lost write.

| Case | What happens | Test |
| --- | --- | --- |
| The listing is behind after a hand-over | `503`, then served whole | `a_lagging_listing_refuses_then_serves_the_recorded_head`, `a_lagging_listing_cannot_hide_a_recorded_head` |
| Hand-overs of every kind over a bucket whose listings lag | Every acknowledged write is kept | sim `hand_overs_in_the_server_order_keep_every_acknowledged_write` |
| An upload is acknowledged while the hold ends | It is in the head, or refused as late | `the_frozen_head_includes_every_acknowledgement_that_succeeded`, sim `the_frozen_head_covers_every_acknowledgement` |
| The same process takes the actor back before its release landed | It carries its own head | `a_re_acquire_inherits_the_head_its_predecessor_froze`, sim `local_evidence_survives_every_same_process_hand_over` |
| Another node had the actor in between | The old head is dropped | `only_a_remote_successor_retires_local_evidence` |
| The record is read once from an old copy | The head stays; the write fails; tried again | `a_stale_read_of_the_record_costs_no_local_evidence`, `a_stale_read_after_an_unverified_hold_never_gives_two_owners` |
| The app was deleted and created again meanwhile | Nothing of the old head is carried | `an_absent_record_carries_nothing_and_its_acquisition_drops_the_entry`, `a_record_below_the_entrys_generation_carries_nothing_and_keeps_it` |
| The head's object was collected by a later generation | Proven by that generation | `a_floor_collected_away_is_proven_by_a_later_generation` |
| It was collected by the holder that recorded it | Proven by the snapshot it left | `an_actor_whose_recorded_head_was_collected_is_taken_over`, `a_floor_its_own_holder_collected_is_proven_by_what_it_left` |
| A snapshot stands above the head | Proven by the links back to it | `a_snapshot_above_a_listed_floor_links_back_to_it` |
| A larger transaction on another branch | It proves nothing | `only_exact_ancestry_or_a_later_generation_proves_a_floor`, sim `only_exact_ancestry_or_a_later_generation_proves_the_floor` |
| A link stays missing | Refused as incomplete after ten listings | `a_missing_link_past_the_bound_is_a_corruption`, `a_missing_link_behind_slow_listings_stays_retryable` |
| A local copy contradicts the record | Set aside; downloaded | `a_conflicting_local_file_is_set_aside_and_downloaded` |
| Refused again and again | The pauses grow, and every kind of request shares them | sim `eviction_and_all_ingress_routes_share_refusal_cooldown` |
| A refused actor and an idle limit | It keeps its idle date | `a_refused_expiry_cycle_keeps_the_idle_origin`, sim `refused_cycles_preserve_floor_stamp_and_idle_origin_until_expiry_can_verify` |
| The taker crashes before its restore is proven | The record still has the head | sim `crash_in_each_unverified_acquisition_window_keeps_the_floor` |
| A holder crashes after it wrote | The head counts as a minimum only | sim `writing_and_parked_crashes_do_not_turn_lower_bounds_into_complete_heads` |
| A restored actor changes hands | The record names the new position | `a_replacement_is_the_recorded_head`, sim `replacement_records_new_position_not_historical_source` |
| The setting, a delete and a new start | The setting decides the version, and survives | `the_app_format_setting_decides_the_record_version`, sim `format_survives_rollback_replacement_and_recreate` |
| Two reads of the setting answer in the wrong order | The older answer is dropped | `an_older_answer_does_not_replace_the_format_read_since` |
| Another object under a segment's key | A conflict, not a landing | `other_bytes_at_the_segment_key_stay_a_conflict` |

## Known limits

- **A crash after a write.** The record then holds the head of the hand-over
  before, as a minimum. If the bucket's listing hides a later write, nobody
  notices. Such a bucket is not supported. For classes with
  [a witness](witnesses.md) the
  second node's copy helps.
- **A clean stop waits 3 s for the last releases.** An actor whose release did not
  land by then counts as after a crash.
- **Two old answers in a row** for one record, with a release landing in between,
  can pass for a success. Such a bucket is not supported.
- **A local copy at the head is not used while the listing is behind,** though it
  could prove the head. The actor waits instead.
- **Records of the app `default/default`, removed by hand while a node runs,** can
  leave an actor refused. Stop the nodes first
  ([deleting an app](../operate/cluster-operations.md#deleting-an-app)).
