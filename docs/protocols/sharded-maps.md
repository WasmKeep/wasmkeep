# Sharded maps

A sharded map spreads one large store over many actors, and can move a range of keys
from one to another while it serves. It is a **preview**. This page says how a move
works, who may serve a key, and what happens when a part is put back by a restore. Why,
and what was rejected, is in [ADR 0049](../adr/0049-sharding-on-the-directory.md) (the
map) and [ADR 0058](../adr/0058-a-restore-brings-back-rows-not-rights.md) (restores).

- To use a map: [Key-value and queues](../kv-and-queues.md#a-store-on-a-map-preview).
- To restore a part of one, step by step:
  [Back up and restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).

The map is SDK code. It runs in the app's own actors. The host has one part in it: it
tells an actor whether it was restored.

These rules hold for classes built with an SDK of 0.19 or later. A part of a map that was built with
an older one is restored by [the older
procedure](../deploy/backup-and-restore.md#with-classes-in-typescript-or-an-sdk-before-019).

<!--
How the parts about TypeScript are marked, so that they can go in one step: every block between
"typescript: begin" and "typescript: end", and the last column of each table in which it is named
"TypeScript". Nothing outside of these speaks of it. What a release will change is marked "0.19.1".
-->

<!-- typescript: begin -->
> **TypeScript.** Shards, keepers and directories can also be written in TypeScript, until 0.21. They move ranges by the
> same steps, but do not follow every rule of this page. Where they differ, a box like this one or a last
> column says so, and [Classes in TypeScript](#classes-in-typescript) says what follows from it. Treat
> Rust classes of an SDK before 0.19 in the same way.
>
> The shards and the keeper of a map are one class, so they are always in one language. The directory is a
> class of its own. And while a deploy reaches the nodes, one shard can run the old code and another the
> new: then only the checks that both sides know are made. Restore no part of a map meanwhile.
<!-- typescript: end -->

## The actors

| Actor | Address | What it has |
| --- | --- | --- |
| Shard `n` | `<class>/<map>.<n>` | The rows of its ranges, and those ranges |
| Keeper | `<class>/<map>` | Which change runs, and the next shard number |
| Directory | `<directory class>/shard:<map>` | The published map: each range, and its shard |

A key has a **point**, a number of 64 bits. A range is a part of these numbers.

- **A change** is a split, a merge, or a move that `repair` makes. A split gives the
  upper part of a range to a new shard. A merge gives a whole range to the shard of the
  range beside it.
- **The source** gives the range. **The target** takes it.
- **One change at a time** for each map. The keeper grants it. It answers a repeated request
  as it did before, and `409 busy` to any other.
- **A shard number is never used twice.** A shard that gave everything away stays. It refuses
  every request for a key, and still answers `check`, `repair` and the other members.

Only the keeper may change the directory's map.

## Who may serve

> **At most one shard serves a key at any time.**

A shard decides by the rows of its own database, in the event that serves the request. It
never decides by a copy of the map, by the caller's word, or from memory. A caller with an
old map gets a refusal, never a wrong answer.

| Answer | When | What the client does |
| --- | --- | --- |
| The row | The key's point is in a range that this shard serves | |
| `409 moved` | The shard has no such range, or keeps it aside | Reads the map again, and tries the shard that it names |
| `503 closed` | The range is on its way, or the shard waits for the map's word | Waits 50 ms, doubling to 800 ms, with some chance in it, and reads the map again: for 10 s in all, unless the app sets another time |
| `503 held` | An operator holds the map | Reports it to the app |

A client tries again only after a shard's own refusal. It never repeats a call that failed in
another way: that write may have been made, and nobody has said so.

**The one rule for starting to serve:**

> A shard starts to serve a range, or serves it again, only if the keeper, asked in that
> same event, says that the map names this shard for the whole of it, and that no change of
> that range runs but the one whose copy it opens now.

No earlier answer, no clock, no other shard and no report stands in for this question. It
is asked by a target that opens, by a source that serves again after it gave up, by a
restored shard, by a step of `repair`, and by `clear_aside`. Without an answer the range
stays closed, and the shard asks again, once a second at most.

What a shard does with the answer, when it was restored or is new:

| The answer | What the shard does |
| --- | --- |
| The map names it for all of the range | It serves |
| The map names it for a part | It serves that part, and sets the rest aside |
| The map names others | It sets the range aside |
| A change of the range runs that this shard has not opened, and the map names this shard | Aside: the newer rows are still at the source |
| Such a change runs, and the map names another shard | It stays closed: the change may still be undone |
| The keeper does not answer, or cannot say whether a change runs | It stays closed |
| Shard 0 of a map that has only just begun: no map yet, or one entry at version 1 | It serves everything |

A target that has already opened, and a source that is cancelling, know what became of their own
change. For them it does not count as one that runs.

There is one exception, for the operator: `clear_aside` with `Reopen`, on a held map, when
no complete copy is left where the map points. The shard first asks every other shard
whether it serves any of the range.

A shard that restarts from its bucket, and was not restored, goes on with what its rows
say. That is not a start.

**A name alone is not enough.** This is how rows would be lost:

1. Shard 0 gives half of its range to shard 1. Clients write to shard 1.
2. Shard 1 gives the range back to shard 0. The directory's map changes, and the keeper dies before
   it notes that.
3. Shard 0 is restored to a moment before step 1.

The map names shard 0 for everything. But the writes of step 1 are at shard 1, fenced, and shard 0
has only old rows. So the directory notes each change, with its range, source and target, in the
very transaction that makes it. The keeper has the note removed when the change ends. With each
answer the keeper says: no change runs; this change runs; or not known. "Not known" counts as if one
ran.

<!-- typescript: begin -->
> **TypeScript.** No shard asks the keeper. A target opens, and a source serves again, by what their own rows
> say. Shard 0 serves everything from its first event. Without a restore that is enough: a target opens only
> when the source tells it to, after the commit.
<!-- typescript: end -->

## A change, step by step

The source drives it, from its alarm. Each step can be repeated.

| Step | What happens | What is durable then |
| --- | --- | --- |
| 1. `asked` | The source gives the request a number, and notes it | The wish, at the source |
| 2. Grant | The keeper checks the map, gives the change a number, picks the target | The grant, at the keeper |
| 3. `copying` | The source sends the rows in pages. It goes on serving. Each write goes into a list of changed keys (`delta`), in the same transaction. Then it sends those keys. | Each page, at the target |
| 4. `closed` | When the last changed keys fit one page, the source stops serving the range (**the fence**) | The fence, at the source |
| 5. Seal | The source sends the last page, which may be empty. The target says that it has all. | The sealed copy, at the target, then the fact, at the source |
| 6. `committed` | The keeper changes the directory's map. A move by `repair` has no such step: the map names the target already. | The map |
| 7. `open` | The target serves | "Serving", at the target |
| 8. `cleaning`, `finishing` | The source deletes the rows, 4,096 at a time. Then the change ends. | First `finishing`, at the source. Then the end: at the target, at the keeper, and last at the source |

Steps 4 to 7 follow each other at once. While they run, nobody serves the range.

**The rules of each step:**

| Step | The rule | TypeScript |
| --- | --- | --- |
| 1. `asked` | The number of a request only rises | The same |
| 2. Grant | Refused if the directory keeps no note of a change. The keeper stores the source's incarnation with the grant. | Neither |
| 3. `copying` | A copy has a random name, and each page names the page before it. The target refuses a page that does not follow, one from an older incarnation of its source, and any page once it has begun to empty the copy. The source notes the number of the last page that the target acknowledged to it. | The target compares the change, the round, the page's number and where it begins. The source *counts* the acknowledged pages, and not those that it learned of by asking. It starts the copy again if the target has a page or a round that it never sent. |
| 4. The fence is given up: no seal in time, or a cancel | The source asks the keeper. It notes a new round, and what comes back to it as "serving, but held". It waits for the bucket, asks once more, and only then serves. What the map gives to others by now goes aside. | The same without the two questions |
| 5. Seal | The seal is for one round. It counts only while the source is closed in that round. | The same |
| 6. `committed` | The keeper reads the map: it must give the source the very entry that it asked for, and for a merge the same neighbour. The directory compares the version, and writes the note in the same transaction. The keeper then looks whether the map that comes back has the change. A repeated `commit` reads the map again. If the change is there no more, it is made again. | The directory compares the version. There is no note. The keeper looks at the map that comes back, as here. A repeated `commit` gets the recorded answer, and the map is not read. |
| 7. `open` | `open` names the change, the range, the round and the last page. A target that is not open yet compares all of it with its copy, asks the keeper, and serves. One that is open compares, and asks nobody. | `open` names the change and the round. A target that is not open yet compares the round, and serves. One that is open compares only the source and the change. |
| 8. `cleaning` | The source enters this step on `200` to `open`, and asks again before each batch. It deletes **only** on `200`. | It enters this step, and deletes, on `200` **and on "that change has ended here"** |
| Emptying a copy (`drop`, `reset`) | The first deletion takes the seal away, in one transaction. Under the hold, the target obeys only a source that says that it is held too. | The seal goes with the last deletion. The target obeys. |

Why the keeper looks at the map that comes back in step 6: the directory answers a number that it knows with
the answer of that time. If the number was used before a restore, that is another change.

**Why step 8 is so strict.** It can delete the only copy. "Ended" says only that the target knows
this change no more. A change also ends by a cancel, or by a `repair` that set an incomplete copy
aside. If the source or the target was restored, "ended" may speak of that. So the source deletes nothing
on it: it sets the rest of its rows aside, and the change ends. It does the same if the target opened
another copy, or if the map does not name the target. On any other answer it keeps its rows and asks
again. (A source of an older SDK names less in its `open`. The target compares what is there.)

<!-- typescript: begin -->
<!-- 0.19.1: the seal -->
> **TypeScript, 0.19.0: a seal over a copy with rows missing.** A `drop` or a `reset` deletes 4,096 rows at a time,
> and the target keeps its seal until the last batch. If the source stops in between, for example because it was
> restored, a partly emptied copy stays marked as sealed. `repair` opens a sealed copy that the map names, and does not see that rows
> are missing. So look at the target's rows before you trust a range that `repair` has opened there.
<!-- typescript: end -->

**What waits for the bucket.** Before one member tells another of a fact, or asks for something that
rests on it, `storage.flush` must have said that the bucket has it. This is so in every class, also
in one that is `batched` or `peer-held`: that a second node holds a write is not enough for a fence
or an opening. Why: a source in a `batched` class could send a write that its bucket does not have,
and then die. Its next owner would not know this write, and the target would bring it back. What an
app's own write is worth stays as the class says. A step that is safe to repeat may be lost, and is
then made again.

**What each part guarantees:**

- *The fence is durable before the last page leaves.* So a source that restarts refuses the
  range too, whatever the map says.
- *Nothing leaves the source that the bucket does not have.* It flushes before each page.
- *A write and its place in the list of changed keys are one transaction.* If they were two, a crash
  between them would leave the target with the old value of a write that was acknowledged.
- *The target applies each page once, in order.* The rows, the number, the id of the page and the seal
  are one transaction. The target's answer says how far the copy is. The source keeps its own note of
  the last page that it tried and of the last one acknowledged, and compares.
- *A key leaves the list of changed keys only when the target names the page that carried it,* not on
  the page's number alone. Say a page with value A gets no answer. The key is written again, with B.
  The page arrives after all. The source builds the page again, now with B, under the same number,
  and the target skips it. By the number, the key would leave the list, and B would be lost.
- *The source deletes only after the target answered its own `open`,* and asks again before each
  batch ([above](#a-change-step-by-step)).
- *The source keeps the grant until its deletion is over and in the bucket* (`finishing`). If it ended
  earlier, another change could bring rows back into a range that is still being deleted.

**A page** has at most 4,096 rows and 1 MiB, or one larger row alone.

**The copy makes room.** After a page the source waits three times as long as the page took,
5 s at most, so that requests for the ranges it keeps are served in between. It does not wait
while the changed keys need more than one page, nor from the fence on.

These sizes and times are defaults. A class can set others.

### A crash, or an answer that is lost

Another node takes the actor, and the source's alarm goes on from the last durable step.

| At | What can be lost | What happens then |
| --- | --- | --- |
| 1. `asked` | The answer to `start`, or the wish itself if the bucket did not have it yet | The caller does not know whether the change began. **Look at the status of the source and of the keeper before you ask again,** not at `check`: it has no line for a change that is still asked for. `503 not durable` means the same: the change is noted, and may still run. If the crash came between the note and the alarm, the change waits until any request reaches the shard: that sets the alarm. |
| 2. Grant | The keeper's answer | The source asks again with the same number, and gets the same answer. The copy and the list of changed keys begin in one transaction. |
| 3. `copying` | A page, or its answer | *The call failed:* the source asks the target how far it is, and goes on from there. *The source died:* it can go on from its own last note, and send a page with the same number and a new id. The target skips it if it has that number, and says which id it has. |
| 4. `closed` | The fence, before the bucket had it | The range serves again. No last page had left, so this is safe. |
| 5. Seal | The target's answer | The source asks, and finds the seal. But if the 5 s are over first, it gives the round up before it asks. The seal is then of an older round, and counts for nothing. |
| 6. `committed` | The keeper's or the directory's answer | The source stays closed and asks again. Only a clear "failed" undoes the change. Silence never does. |
| 7. `open` | The target's answer, or the opening itself | The source stays closed, deletes nothing, and sends `open` again. A target that is open says so. |
| 8. `cleaning` | A part of the deletion | Each further batch is asked for anew |
| 8. `finishing` | The answers to the end, or the source's own last note | The source tells the end again: to the target, then to the keeper. It may do so when the grant is free already, and another change runs. Both answer as before, and nothing else happens. |

### When something does not answer

| Situation | What happens |
| --- | --- |
| No seal within 5 s of the fence | The source gives the fence up: [step 4](#a-change-step-by-step). This is a new **round**: a late seal of the old round counts for nothing. The 5 s say when it begins to try, not when it serves. |
| After the seal | The source does not serve again by itself. The map may already name the target. |
| The directory refuses the commit | The change is undone, as by a cancel |
| Writes come faster than the copy | `status` says `stalled` after 5 minutes. After an hour the source gives up. |
| `cancel` | Accepted until the source has seen the seal. A range that was closed serves again as in step 4. Then the target drops its copy, and the grant ends. `200 cancelling` says that the cancel began. It does not wait for the bucket: if the source's node dies just then, the change may go on. Look at the status. |

These times are settings of the class (`close_budget_ms`, `stall_after_ms`,
`give_up_after_ms`).

**How long is the range closed?** For several waits on the bucket, one after the other. Nothing
bounds it: if the keeper, the directory, the target or the bucket does not answer, the range is
unavailable for as long. It is never served twice.

### What the keeper checks

| Rule | Why | TypeScript |
| --- | --- | --- |
| **A grant** is refused if the directory keeps no note | Without the note, a restored shard could serve during a change | Granted |
| **A commit** needs the map, read in that event, to give the source the very entry that it asked for, and for a merge the same neighbour. If the change is in the map already, it is simply answered. | After a restore the map's version can come again, with other entries | The version, and the map that comes back |
| **A repeated call** gets the first answer again: `begin` by its number and arguments, `commit` if the map still has the change, `end` always | An answer can be lost | The same, but `commit` from the record |
| **A grant that ends without a commit,** because its source was put back or a `repair` ends it, is first *shut out* at the directory. The directory says whether the change was made. If not, it raises the map's version. | A `commit` of that change can still be on its way. It then meets a conflict. | The grant ends at once |
| **An answer waits for the bucket** | What it rests on could be lost otherwise | The same |

**The number of a change does not come again.** `repair` sets the next one past every number that a
shard or the keeper knows, and past the clock in milliseconds. A source sets the number of its request
past the clock too. This matters if every actor that knew a number was put back: a later restore of
one of them could then take a new change for its old one. The clock prevents it, as long as the
clocks differ by less than the 31 s of a restore, and the map begins fewer than one change per
millisecond on average.

<!-- typescript: begin -->
<!-- 0.19.1: the counters of a restored keeper -->
> **TypeScript, 0.19.0: a number can come again.** A keeper that was restored has forgotten the changes and the shards
> since that moment. `repair` raises its numbers, but **only if it has something else to do as well:** on a
> clean report with nothing to do it returns at once, in both languages of `Admin`. Say a split and a merge
> back are over, and the keeper is restored to before the split. The ranges agree, so `check` is clean. The
> next split takes the same change number, and the same number for the new shard: a retired one, that has
> seen this change end and refuses the copy. The numbers are not set past the clock either.
<!-- typescript: end -->

## Reading and writing through a map

A client finds the shard in one of three ways. A wrong guess costs calls, never a wrong
answer.

| Route | Calls | For |
| --- | --- | --- |
| `Shape(n)` | 1; 3 after a miss | A front. It computes the shard from the number of entries. Only for a map that `setup` alone has built. |
| `Snapshot` | 1; 3 after a miss | An actor that keeps the map in memory |
| `Directory` | 2 | A caller that keeps nothing. Every request goes through one actor. |

- **A key's version** is counted by its shard. A move keeps the version of each row, and raises the
  target's counter to at least the source's. So a compare-and-set still succeeds after a move if
  nobody has written the key since, and fails if somebody has. **No version is given twice** (from 0.19.3), or a
  compare-and-set would succeed over a value that its client never saw. So a shard that was put back, or whose
  rows `clear_aside` reopens, takes its counter past the clock: its versions jump, to about 1,770,000,000,000,000. And
  when `repair` compares two shards, the one that the map names goes on from the other's counter. Versions grow;
  nothing says by how much. ([What is not covered](#known-limits).)
- **A listing** asks each shard that the map names. It is accepted only if the answers cover the whole
  space once. It is not one moment across shards.
- **No operation spans two keys.**

## A map that splits by itself

Off by default. With `Admin::auto(policy)` the keeper reads the size of every shard, and asks for one split
or one merge as an operator would.

<!-- typescript: begin -->
> **TypeScript.** A keeper in TypeScript runs no policy.
<!-- typescript: end -->

| Setting | Default | Meaning |
| --- | --- | --- |
| `interval_ms` | 5 min | Between two readings |
| `split_above` | 64 MiB | A larger shard is split at the middle of its bytes |
| `merge_below` | 16 MiB | Two neighbours that together stay below this are merged |
| `merge_after` | 6 | For how many readings in a row |
| `gap_ms` | 10 min | Between the end of any change and the next automatic one |
| `max_shards` | 64 | No split at this number of entries |
| `min_shards` | The number of entries when it was set | No merge at this number or below |
| `reopen_limit` | 3 | An automatic change that was fenced and served again so often is cancelled |
| `max_numbers` | 4 times `max_shards` | It stops when shard numbers reach this: each reading asks every number given so far |

`merge_below` may be at most half of `split_above`. So a split is not merged back at once. It is,
later, if enough is deleted.

**It stops when something is not as expected, and says why:** the map is held (`held`), a
reading finds what `check` would report (`check`, `rewound`), three readings in a row had no
answer (`silent`), all the bytes are at one point (`one key`), a shard refused three times
(`refused`), an automatic change did not commit (`not committed`, `reopened`), `too many
shards`, or a store that reports no size (`no size`). Only another `Admin::auto` starts it
again.

The keeper reads no shard while a change runs. It starts nothing while a shard is in one.

## The host: an actor knows that it was restored

This is for any actor, not for shards only.

**An incarnation** names a stretch of an actor's life that no restore and no delete cut. Its
form is `<scope>.<n>`: 16 hex digits, and the number of restores.

| What happens | The value |
| --- | --- |
| Failover, move, sleep, restart, upgrade, deploy | The same |
| `actor restore` | `n` is one more |
| A delete and a new life; `deploy --recreate`; a whole-app `backup restore` | Another scope |

- An actor reads its own with `env.get("WASMKEEP_HOST_INCARNATION")`, in every event. The
  prefix `WASMKEEP_HOST_` is the host's: configuration and secrets refuse such names.
- **No value means "not known", and never "go on".** It is missing on the front, before the
  first `on-init` was recorded, and after `delete-self-durable` in the same event.
- On a call between actors the host adds `x-wasmkeep-caller-incarnation` and
  `x-wasmkeep-incarnation` (the called actor's own). A guest can set neither.
- Two values of one scope are in order. Two scopes have no order.
- **A rewind that is not the host's is not seen:** objects of the bucket, or a data directory,
  put back by hand.

**A restored actor waits 31 s before it runs.** A call that it sent just before the restore
could still arrive somewhere, as if it were new. Two rules prevent this:

1. A node starts no event for an actor's call that is older than 30 s, by the time in the
   call's signature. The sender has given up by then.
2. A restored actor answers `503` for those 30 s and the largest skew of the clocks. The restored
   data says that it was restored, and later that the wait is over. A next holder that does not find
   the end of the wait there begins the wait anew.

Not
covered: a client's own request sent before the restore, and whatever the actor sent out of the
platform.

## A shard that was put back

A restore brings back a shard's rows, and also a row that says "I serve this range". That may
be long over. So:

> **A restored shard has its rows, and no right to act on them.**

<!-- typescript: begin -->
> **TypeScript.** A shard goes on as its rows say: it serves what it served, and drives the change that it was in.
> Its versions go on from the moment of the restore too, and can come again.
<!-- typescript: end -->

Every shard and the keeper store the incarnation that they last ran as. They compare it with
the host's in every event, before anything else. If it is the same, that is all. If the host says
none, they answer `503`. (A shard that has stored none yet takes one that ends in `.0`: a first
life. With a higher count it was restored before it had this rule. It then leaves as below, once its
keeper has the rule too.) If the two differ, the shard was put back, and leaves everything in one
transaction, without a call to anybody:

| What the shard has | Becomes |
| --- | --- |
| A range that it serves, or had fenced as a source | `closed`: whole, as of the moment of the restore |
| A range that it had begun to clean | `aside`: some rows are gone |
| A copy that it was receiving, sealed or not | `aside`: rows may be missing, and the source may have served since |
| Its part in a change, and the list of changed keys | Gone, unless it is a target that had opened: its source waits for that answer. It can go on giving it before it serves again. |

Then it tells the keeper that it was put back, even if it has no range, and asks for each closed
range. What becomes of it is in [the table above](#who-may-serve).

**Aside** means: the rows are kept, and nobody is served from them. No restore, change or `repair`
deletes them. An operator exports them, and clears them with `clear_aside`, whose `Drop` deletes them.

### What becomes of the change

The partner is not told. It asks the keeper, a target once a minute.

| Put back | How it ends |
| --- | --- |
| The source, before the commit | The keeper has the directory shut the change out, and the grant ends. The source serves again if the map names it. The target's copy goes aside. |
| The source, after the commit | A target with the sealed copy opens it, or has opened it, and ends the change. The source's rows go aside. If the target's copy is not whole, that goes aside too, and the range waits for the operator. |
| The directory, to before the commit, after which a repair took the change on | The map names the source again, so the target does not open. The source asks the map before it deletes anything, and serves again. |
| The target, to before its first page | The copy starts again |
| The target, to the middle of its copy | The same, but the half copy is aside, and in the way until the operator clears it: `check` says `blocked`. This holds until the source begins to clean, also after the commit: it is fenced then, and has every row. |
| The target, to before an earlier change took the range from it | Its rows from then go aside, and are in the way until the operator clears them: `blocked`. The source stays fenced and has every row. If the keeper was put back too, `repair` has it take the change over (`taken` in its `status`), so it grants no other meanwhile. With a source before 0.19, or such a keeper before 0.20, the change is cancelled instead, and both copies are aside. |
| The target, to a moment when it had opened | It tells its source so, and the change ends. Whether it serves is another question, which it asks the map. |
| The target, to before it opened, after the source began to clean | **The operator's.** Some rows are only in the target's history. The source keeps what it still has. `check` says `lost` or `stale`, and `repair` refuses. |

If a fenced source hears that its target has opened, though it never saw its own seal, it asks the
map. If the map gives all of the range to another shard, it sets its rows aside and ends the change.
Else it waits. **It deletes nothing, and does not guess which copy is newer,** since either can be:

- The target was put back twice, the second time to after it had opened. The source served in
  between, and has newer rows.
- The source had a seal, the commit was refused, and it served again and took writes. Then the target
  was put back to a moment when it had opened. "It was sealed once" says nothing about the rows of
  now.

**The restore sets an alarm.** A restored actor that nobody calls would not run, and the change
would wait for it for ever. So the restore sets the actor's alarm to the moment of the restore, if
it is a shard or a keeper and has no earlier alarm. The host knows them by their tables. A class of
your own around the shard's handlers must set its own alarm again at each run.

**No new call may wait for its own caller.** An actor runs one event at a time. Two members that call
each other and wait stand still for 30 s, and nobody refuses them. So a shard that was put back tells
the keeper, and never its partner. Three such pairs exist all the same
([the list](#calls-that-can-wait-for-each-other)). Add none.

## A keeper or a directory that was put back

The keeper then is **not confirmed**. It answers `503` to `begin`, `commit`, `end`, and to every
question about the map or a change. So no change begins, none is committed, and none ends. No shard
starts to serve. What needs none of these answers goes on: shards that were not restored serve, a copy
that runs sends its pages, and a source whose target is open deletes. **It is no hold.** Only `repair`
confirms the keeper.

It is not confirmed if:

- its own incarnation differs from the one that it stored;
- the directory's differs from the one that a `repair` confirmed, or the directory's node gives none.
  The map's version does not tell: a map put back to a later moment goes forward, as if by a
  change;
- the map's version is below one that it has seen;
- it was set up over a map that has already lived.

**A directory that does not know the question,** since an older SDK built it, is another case. A keeper
that was confirmed goes on answering, by the map's entries and version. But it begins no change there,
and `repair` cannot confirm it there. `check` says `old-directory`. A restore of such a directory shows
only if its version went back.

<!-- typescript: begin -->
> **TypeScript.** A directory in TypeScript is such a directory. A keeper in TypeScript has none of this: it never
> knows that it, or its directory, was put back. It answers, and counts on from the numbers that it has.
<!-- typescript: end -->

**A map that has lived** has another version than 1, more than one entry, or a shard 0 that says
so. The keeper does not ask shard 0, since shard 0 may be asking the keeper. So `setup` has two
steps. The first stores nothing, and answers `409`: ask the first shard. The caller asks shard 0
and calls `setup` again with its answer. `Admin::setup` does this by itself.

## Holding, checking, repairing

**The hold.** The configuration value `WASMKEEP_SHARD_HOLD` names maps, separated by commas or spaces,
or `*`. Set it by a deploy, never in one node's own file: a node without it would serve.

| Under the hold | |
| --- | --- |
| A request for a key, a listing, `start`, `cancel` | `503 held` |
| A shard's own next step of a change | Not taken, and looked at again every 10 s. Except a move that `repair` started or took over. |
| The deletion of expired rows | Not done |
| `status`, `inspect`, the steps of `repair`, `clear_aside` | Served |
| The calls of a change that another shard makes | Served. But a `reset` or a `drop` must say that its source is held too. |
| The keeper | Is never held. A policy stops. |

**The hold does not take back a call that has left.** Wait 31 s after it reached every node, before you
restore anything.

**`check`** reads the keeper, the map, and the shards from 0 to the highest number that you give.
Take this number from the bucket (`wasmkeep actor list TENANT/APP CLASS --map MAP`), with the shards
that serve nothing any more.

When it says clean, **this holds:** the keeper, the map and all these shards answered. Every range is
served by the shard that the map names and by no other, or is in a change that a line names. No change
that has a grant, and no grant, is left over that no line names, with one exception.

**This does not follow from it:**

- *That no change is about to begin.* A source that still asks for its grant has no line. Nor has the
  keeper's grant for it, if only the answer was lost. Ask `status` of the source and of the keeper.
- *That it saw every shard.* A number that is too low shows only if the map, or its note, names a
  higher shard. If both were restored to before that shard existed, nothing says so, and it can have
  the only current rows.
- *That the shard which serves has the newest rows.* `check` compares ranges and changes, never keys.
  Only `repair` compares keys.
- *That nothing is left to do.* A clean report can have rows aside (`aside`), shards that wait for the
  map's word (`waits`), a change that goes on after the hold (`change`), shards that are not held
  (`not-held`) and a directory of the older kind (`old-directory`). Read the lines.

It says nothing of rows that only a history or an export has.

**`repair`** works in rounds: `check`, a plan, its steps, and `check` again, until nothing is left
that it can do. It refuses if a shard does not answer or is not held, if the map or its note names a
shard above the highest number, or if a range is `lost` or `stale`.

*While the keeper is not confirmed,* no row moves under the hold, and nobody can say yet what will become
of a change. So a repair (from 0.20) asks first, then only takes away, then confirms, and only after that gives:

1. **It compares,** for each range, the shard that the map names with every other that has rows there. No
   change counts as bringing them. If a shard serves what the map gives to another, mostly because the directory
   was put back, that range is on the list also if no row differs. It stops with the list, and has changed
   nothing.
2. Every shard that serves what the map gives to another sets that range aside, and leaves the
   change that it is in there.
3. Changes that are left over end: at their source, which closes its range and waits for the map's word, and
   then the target's copy goes aside. Nothing is cancelled here, since a cancel deletes the copy. A change past
   its commit, or whose target the map names, stays: that target has to serve.
4. It reads and compares everything again. Then, with no step between, it confirms the keeper, in one
   transaction: the numbers are raised, and the keeper stores the map's version and the directory's incarnation.
   The keeper refuses if the map, the directory or the keeper itself is not the one that was read. An old note
   of a change that no shard is in goes.
5. The restored shards come back by themselves, since the keeper answers now, and the changes that stayed go on.
   One is taken on from its commit only if its target has no newer row at that moment, nor another of the same version.
   A target that only lacks rows gets them.

**Not the other way round.** As soon as the keeper is confirmed, a restored shard may serve what the
map gives it. If another shard still served that range by a later map, there would be two. And if the list came
after that, whoever stops at it and lifts the hold would have older rows served. A move and a commit come after the
confirmation all the same, since a keeper has to grant them: neither leaves a row behind that was not compared.

*With a confirmed keeper,* it ends or finishes changes that were cut off. Of two shards that serve a
range, the one that the map does not name sets it aside. A range that only a wrong shard serves is moved
to the right one, by the steps of a change, if that one has nothing there. If it has something, the
range goes aside. A move can be `blocked` by rows aside: `repair` then returns the report, and the
operator has to clear them.

**A change that `repair` ends is ended at the source first.** The source forgets it, without a word
to the target. Then the target's copy goes aside, and at last the grant ends. If `repair` is cut off
in between, nothing commits, opens or deletes, and `check` is not clean. The other way round, an
older source would be left beside a target that says "ended", take that for "opened", and delete the
only rows that anybody serves. (One case is the other way round: a source whose range serves again,
but is still held. It only copies, so nothing is committed.)

**`repair` can return a report that is not clean,** when its next plan would be the same as the last. What is
left is the operator's. **Keep the hold until `check` is clean.**

<!-- typescript: begin -->
> **TypeScript.** The keeper only raises its numbers ([not always](#what-the-keeper-checks)), and is never "not
> confirmed". The shards obey each step, compare no incarnation, and do not ask the keeper. A clean report
> does not say that no shard was put back.
<!-- typescript: end -->

**The list of rows that the map leaves behind.** Before the steps of each round, and once more
before it returns, `repair` compares: for each range, the shard that the map names, with every other
that has rows there. It counts the keys that the named shard lacks, has under a lower version, or
has under the same version with another value or another expiry. If there are any, it stops
(`Error::Newer`), shows the counts and at most 100 keys for each range, and goes on only when it is
called again with that list (`repair_accepting`). The last comparison is made however the rounds
end, also if the hold was lifted meanwhile: only then can a client have written. Without the hold it asks for
nothing: a list would be another one by the time that somebody has accepted it. The report says `not-held`, and
`left-behind` for each range.

> **From 0.20 you accept exactly the rows that were compared.** The value that you hand back has the
> incarnations of the keeper and the directory, both shards with theirs, the range, the counts, the newest
> version, and a digest over every key that differs with its version on both sides, shown or not. `repair`
> compares again in the same call and goes on only if all of it is equal. A row that a client wrote since,
> because the hold was lifted and set again, stops it with the new list. The value also has the moment for
> which a row counted as expired, and the second comparison is for that moment: sessions that expire while you
> read make no other list. (It has the map's version too, which says nothing here: a repair's own steps move
> it.) The keeper keeps what was accepted (the last 200), and a later `repair` stops again as soon as anything
> of it has changed: also if only the served side did. The digest finds changes; it is no proof against
> somebody who forges one. A shard of 0.19 gives none, and judges expiry by its own clock: then the two shards
> and the range are compared, as in 0.19, and the keeper keeps nothing.
>
> In 0.19, what you accept is the two shards, their incarnations and the range: rows written since are
> accepted unseen. Never lift the hold between the list and the `repair` that accepts it.

The list leaves out:

- rows that the plan or a running change brings to the named shard, and a copy that the named shard is
  sending;
- keys that have expired, and keys with the same content under another version;
- **a key that has a higher version on the named shard, though its last write was at the other one.** Each
  shard counts its own versions. (A shard that was put back gives higher ones than any before, from 0.19.3.)
- a pair in which one shard runs an older SDK. `Admin::advice` names these ranges (`Not
  compared`), and so does `repair` if it stops for others. **A `repair` that does not stop says nothing
  of them.** Ask for the advice of its report too.

So an empty list, or one that you accepted, does not say which write came last. The rows stay aside, and
`check` names their shard.

**Each step is for one incarnation.** A step at a shard carries the one that was read, if that shard
said one. A shard that was put back since refuses it, and `repair` plans again. `abandon`, at the
keeper, names the change instead.

**`clear_aside`** works on a held map, on one range of one shard. Do not leave rows aside for long:
a later change that would bring the range back, an automatic merge too, stops there.

| | `Drop`: the rows are deleted | `Reopen`: they are served again |
| --- | --- | --- |
| Allowed if | The shard that the map names serves all of the range, and `check` is clean. Or the rows are what blocks a change whose source has the range whole. Or the copy was never opened, and another shard serves all of the range. | No other shard serves any of it. The map names this shard, or every other copy was never opened. |
| Compared with what you saw | The shard's incarnation, and the number of rows: not more than you say | **Nothing** |
| Asked again at the shard | Before each batch of 4,096: is each shard that serves the range still the incarnation that was read? | The keeper. If the map names another: every shard, whether it serves any of it. |
| A copy that was never opened | | May lack rows. It is reopened only if no other shard has a range over it, in any state. |

Why `Drop` asks before each batch: a shard that serves the range could be put back meanwhile, to a
moment when it lacks just the rows that are deleted here.

**What this does not protect against:**

- *A `Reopen` that arrives late.* It names no incarnation. If the shard was restored meanwhile, and has rows
  aside in the same bounds, those are served, if the checks of that moment pass.
- *A restore of a source that serves nothing.* `Drop` asks again only the shards that serve the range. If the
  rows blocked a change, the source that has the range whole is fenced, and is not asked.

So while you clear a range, restore nothing, and wait 31 s before you do.

<!-- typescript: begin -->
> **TypeScript.** A shard does not know the call, and keeps the rows aside. As the shard that *serves* the range
> it says no incarnation, so `Drop` cannot see that it was restored. The list of rows leaves out every pair
> with such a shard.
<!-- typescript: end -->

**An older map over healthy shards.** If only the directory was put back, `repair` would keep the older
map and take good ranges out of service. If the reports show that a shard had its range from a later
map, `check`'s advice, and `repair` before it stops, give the command that puts the directory forward again. It
is only advice: the map can go forward only if the bucket still has the history of that moment, an
hour by default. `lost` and `stale` have advice of their own.

**What `repair` cannot tell:** a key that a client deleted looks like one that is missing. And
versions do not say which write came last, since each shard counts its own. Export and compare
before you clear anything, and before you lift the hold.

## Whom a member believes

Another actor may be restored after it said something. So everything that one keeps of another is
compared by something that a restore does not bring back, or it is not kept.

| Who keeps what | Compared by | TypeScript |
| --- | --- | --- |
| Any: who it is itself | The host's incarnation | Not compared |
| A shard: whom the map names | Not kept. Asked in the event. | Not asked |
| A source: how far its target is | The target's answer, against the number of the last page acknowledged to it. Fewer: the copy starts again. | The same against a *count* of the acknowledged pages, which can be too low. Then a target put back by one page goes unseen. |
| A source: that its target has the copy, before it deletes | `200` to an `open` that names the copy: change, range, round, last page | `200` to an `open` for the change, or "ended" |
| A target: its source | The incarnation, with each call of the change. One older than the last heard, in the same scope, is refused. | The source's name |
| A shard: the changes it has seen and ended | Their numbers | The same |
| The keeper: the directory | The incarnation, and the version | Not compared |
| The keeper: the source of its grant | The incarnation, stored with the grant | The source's name |
| The keeper: the map that a change was asked for | The version **and** the entries | The version, then the map that comes back |
| `repair`: every shard, the keeper, the directory | The incarnation, in the steps that change them | Not compared |
| The operator: the list of rows that was accepted | All that was compared, with a digest over the keys and their versions; before 0.20 the incarnations of both shards and the range | Not kept |
| A client: its copy of the map | Only a hint. The shard decides. | The same |

**A new fact of this kind needs its line here.**

These rules guard a deletion, and stay for that reason:

- a target that answers with fewer pages than it had confirmed gets the copy again from the start;
- a target refuses an older incarnation of its source;
- a `reset` names the copy that it empties, a page names the page before it, `open` names the last page;
- a target that begins to empty a copy takes its seal away in the same transaction, so that a copy
  with rows missing is never opened, by its source or by `repair`;
- "ended" proves nothing to a source that cleans.

**A copy's name is no protection against a restore of the target.** The name is in the database, and
comes back with it. A late `reset` of the old copy would then match, and empty the restored one, which
may be the only one with some rows. What prevents it: a target that was put back leaves the change and
sets the copy aside, before it looks at any call. Do not let it keep the copy "to save the work".

### Calls that can wait for each other

No simulation shows two actors that each wait in the other's queue, since it runs one event at a
time. Check a new call between members against this list by hand. Each of these ends after 30 s at
most, as if there were no answer, and is made again.

| One waits for | While the other waits for it | When |
| --- | --- | --- |
| The keeper, for a shard (its policy reads or starts it) | The shard asks the keeper | A map with a policy, while no change runs |
| A shard, for the map's shard (`have`, for `repair`'s list) | That one sends it a page | A `repair` of a map that is not held |
| A shard, for all others (`inspect`, to clear a range) | One of them does the same | Two operators at once |

### Calls that arrive late

The fields that name a copy may be missing, from a caller of an older SDK. Such a call is served, and
compared by what it has.

| The late call | Why it does no harm |
| --- | --- |
| The keeper's change of the map | A grant that ends without a commit ends only once the directory has shut the change out. From 0.20.2 a repair that cancels a change past its fence waits for that too, before the target drops its copy and the range serves again: so the change is made with a server for the range, or never. While the directory does not answer, the source stays fenced |
| The keeper's note, after the change ended | Removed at the next question if the keeper knows that it ended. Otherwise it counts as a change that runs, until a `repair`. |
| `commit` of a source that was put back since | Made, if the keeper has not heard of the restore: the source then learns that it runs. Refused otherwise. |
| `begin` of such a source | Its next call ends the grant |
| `begin` of a change that ended | A source's requests are numbered, and an older one is refused |
| `page` | It names its change, its round, and the page before it. The first page of a change that has ended is refused: the shard remembers the highest number that ended. |
| `reset` | It names the copy by its random name. Of another copy it is refused. |
| `open` | It names the last page of the copy |
| `drop` | It names **only the change**. It deletes a copy that was not opened, from the very source that sends the `drop`, and never what is open or aside. Under the hold it must say that its source is held too. |
| Any of these four, from before a restore of the source | Refused, once the target has heard the source's later incarnation. Before that, only the wait of 31 s protects. |
| `raise`, a step of `repair`, a `Drop` | Only under the hold, and only for the incarnations that were read |
| `abandon` | Only under the hold. It names a change, whose number does not come again. |
| A `Reopen` | Only under the hold. It names no incarnation: [see there](#holding-checking-repairing). |

## The bytes

The calls go to paths under `wasmkeep-shard/v1/`. That prefix is frozen: a caller of any SDK
reaches a shard of any other. Numbers have 64 bits. Texts have a length in front. **A reader
ignores what follows the fields that it knows.** Another meaning needs a `v2`.

- Between members, `404` means "I do not know that question", "no such change" is a `409`, and `503` is
  asked again. To a client, `404` can also be the answer for a key that does not exist.
- What a newer keeper adds to `status` goes only to a caller whose body asks for it.
- A refusal `409 moved` has the map's version, and the shard that the range went to if the caller
  sent `x-wasmkeep-shard-hint: 1` and the shard knows it.
- An answer about a key that was served has the header `wasmkeep-shard-version`: the version of the range
  that served it.

**The calls between the members,** all under that path. An operator's calls are in
[Key-value and queues](../kv-and-queues.md#a-store-on-a-map-preview).

| From, to | Call | What it asks |
| --- | --- | --- |
| Source, keeper | `begin` | A grant, for a numbered request |
| Source, keeper | `commit` | The change of the map |
| Source or target, keeper | `end` | The end of the grant. From a target only if its source was put back. |
| Shard, keeper | `named` | Whom the map names for a range, and whether a change runs |
| Target, keeper | `fate` | What became of a change: ended, granted, committed, or committed and its source put back |
| Source, target | `page`, `progress` | Take this page; how far are you? |
| Source, target | `open`, `done` | Serve this copy, or say that you do; the change is over |
| Source, target | `reset`, `drop` | Empty the copy, to begin again or for good. 4,096 rows for each call. |
| `repair`, shard; that shard, the named shard | `beside`; `have` | Compare your rows with that shard; what do you have of these keys? The content is sent, not a digest: no SDK carries a strong one. |
| A shard that clears a range, every other | `inspect` | Which ranges, and which incarnation? |

The keeper calls the directory under `wasmkeep-directory/v1/`: `create`, `split`, `merge` and
`entries`. And four calls about [the note](#who-may-serve): `named` (the map, its note and the
incarnation), `note` and `settle` (write it, take it out), and `fence` (shut a change out). Only the
map's owner may make these four.

<!-- typescript: begin -->
> **TypeScript.** Unknown there, and answered with `404`: at a shard `beside`, `have`, `aside` and `middle`; at a
> keeper `named`, `fate`, `accept-exactly` (`accept` in 0.19), `auto` and `policy`; at a directory `named`, `note`, `settle` and
> `fence`.
<!-- typescript: end -->

The vector files hold examples that every SDK must read and write alike. They do not cover every
message. They are in `crates/wasmkeep-sdk/src/shard/`:

| File | What it fixes |
| --- | --- |
| `wire-vectors.txt`, `wire-019-vectors.txt` | The bodies of messages |
| `check-vectors.txt`, `client-vectors.txt` | Serve or refuse; what a client does then |
| `page-vectors.txt`, `step-vectors.txt` | What a target does with a page; a source's next step |
| `shape-vectors.txt` | The cuts of `setup`, and the shard of a key |
| `incarnation-vectors.txt` | How incarnations are compared; what a target notes of its source; `reset` and `drop` |
| `report-vectors.txt`, `advice-vectors.txt`, `older-map-vectors.txt` | What `check` says and advises |
| `repair-vectors.txt`, `repair-019-vectors.txt`, `aside-vectors.txt`, `accepted-vectors.txt` | The plan of `repair`; what may be cleared; which rows were accepted |
| `policy-vectors.txt` | What the policy decides |

**Names that others rely on, and that must not change:**

| Name | Who relies on it |
| --- | --- |
| Tables `wasmkeep_shard_keeper`, `wasmkeep_shard_meta`, `wasmkeep_shard_ranges` | The host: for the alarm of a restore, for idle limits, and to refuse `actor delete` of a part |
| Column `own` of `wasmkeep_shard_life`, table `wasmkeep_directory_note` | `wasmkeep actor restore`: it asks where a member does not follow these rules |
| `WASMKEEP_HOST_INCARNATION`, its prefix, the form `<scope>.<n>` | Every SDK, and any app |

## Failure cases

The model runs the real handlers of shards and keeper over simulated storage, calls and
time. It is in `crates/wasmkeep-sdk/src/shard/model*.rs`. "Node" marks a test on real nodes.

What these tests show, and what not:

- In the tests named `…_kills_of_…` the change has begun, and then one actor is killed at each of its
  calls and storage operations in turn, once with its last commits lost and once with them kept.
- The other searches run many random or listed schedules. That is not every schedule.
- "No row lost" means that some shard still has it. The range may be unavailable, and the newest value
  may be aside.

### Changes

| Case | What happens | Test |
| --- | --- | --- |
| The source, the target or the keeper dies, at every call of a split | The change ends; no key lost or served twice | `split_kills_of_the_source`, `split_kills_of_the_target`, `split_kills_of_the_keeper` |
| The same in a merge | The same | `merge_kills_of_the_source`, `merge_kills_of_the_target`, `merge_kills_of_the_keeper` |
| Calls lost, late, repeated, in random orders | The same | `random_schedules` |
| The source's node dies during a split | Another node goes on | `a_split_resumes_on_another_node_after_its_node_dies` (node) |
| A seal arrives after the source served again | It moves nothing | `a_late_seal_after_a_reopening_moves_nothing` |
| The directory refuses the commit | Undone | `a_directory_refusal_at_commit_undoes_a_sealed_change` |
| The copy never ends | Reported, then given up | `a_stalled_change_is_reported_then_gives_up` |
| A key is written while its page is on the way | It stays in the list | `a_key_leaves_delta_only_on_the_answer_naming_its_page` |
| Requests for the range that the source keeps | Served between the pages | `the_range_a_source_keeps_answers_while_it_copies_the_other` (node) |
| A caller of another release | Understood, both ways | `a_map_of_one_release_serves_a_caller_of_another` (node) |

### Restores

| Case | What happens | Test |
| --- | --- | --- |
| One actor put back, at each step to each step before | No row lost, one server | `one_restore_at_each_step_ends_without_an_operator` |
| Any actors, any moments, several times | The same | `every_combination`, `histories_with_any_restores_lose_no_row`, `any_actors_put_back_or_deleted_twice_end_repaired` |
| No operator does anything | Some ranges wait; no row is lost | `restores_with_no_hold_cost_no_row_and_end` |
| A restored shard's node is killed | It still finds out by itself | `a_shard_put_back_finds_out_by_itself_though_its_node_is_killed` (node) |
| Its first event is a listing, or an alarm | It compares there too | `a_listing_as_the_first_event_shows_nothing_given_away`, `an_alarm_as_the_keepers_first_event_starts_nothing` |
| A node that gives no incarnation | Nothing is served | `a_node_that_says_no_incarnation_serves_no_shard` |
| The map says "merged to me", but the newer rows are elsewhere | The note stops it | `a_keeper_that_dies_before_its_own_note_finds_it_in_the_map` |
| A call from before the restore arrives after it | It takes nothing | `a_late_call_to_an_actor_put_back_takes_nothing`, `a_slow_commit_lands_after_its_source_was_put_back` |
| The commit lands after its grant ended | It changes nothing | `a_commit_that_lands_after_its_grant_ended_changes_nothing` |
| The map is put back, then forward | The keeper is not confirmed | `a_map_put_back_alone_goes_forward_again`, `the_directory_put_back_and_forward_again_ends_repaired` |
| The keeper is deleted and set up again | It trusts only shard 0's word | `a_new_keeper_over_a_map_that_lived_gives_no_old_number`, `a_keeper_that_dies_while_it_is_set_up_is_not_trusted` |
| `repair` is cut off after any step, and the hold is lifted | No row lost | `a_repair_cut_off_after_any_step_loses_no_row_once_the_hold_is_lifted` |
| The rows of the map's shard are older, by their version | Listed before anything is done | `the_list_says_which_keys` |
| The last write was at a shard that the map no longer names | It is kept, and `check` names its shard with `aside`. | `a_last_write_on_a_shard_that_was_put_back_is_told` |
| A client holds a version from before a restore | Nobody gives it again to another value | `a_shard_that_was_put_back_gives_no_version_again`, `a_shard_that_is_named_again_gives_no_version_that_another_gave`, and every write of the model |
| An operator follows the advice to the letter | It ends | `the_advice_followed_to_the_letter_ends` |
| A whole app restored from a backup | Nothing is lost; the map waits for `repair` | `a_backup_restored_whole_loses_nothing_and_ends` |
| Clients ask a shard that waits | It asks the keeper once a second at most | `a_shard_that_waits_asks_the_keeper_once_a_second_whatever_its_clients_do` |

### The policy, and the host

| Case | What happens | Test |
| --- | --- | --- |
| Automatic changes under faults, at every step | As for any change | `automatic_changes_at_every_step_under_faults` |
| A policy that would split for ever | It stops, with its reason | `a_policy_that_would_split_forever_stops_with_its_reason` |
| A late wish of a policy that was switched off | Refused | `a_start_the_policy_no_longer_stands_behind_is_refused_at_begin` |
| A restored actor is asked too early | `503` until its wait is over, on any node | `a_restored_actor_answers_nothing_until_its_wait_is_over`, `the_next_holder_waits_from_the_start` (node) |
| A call is too old | Not started | `a_node_starts_no_call_sent_too_long_ago` (node) |
| A failover during a restore | It counts once | `a_failover_in_the_middle_of_a_restore_counts_it_once` (node) |

## Known limits

**This was searched, not proven.** The model stands in for the host, runs one event at a time, and
uses three shards at most. A directory that dies, an upload that falls between two commits, and a
hold that has not reached every node are not in it.

- **The keeper, the directory and shard 0 all deleted** while other shards exist: nobody can say
  that the map has lived, and two shards may serve. `wasmkeep actor delete` refuses to delete a part
  of a map.
- **Two operators who repair at once** are not kept apart. Each step is checked by its shard.
- **Rows are kept, not merged.** A key that was deleted last on a shard that the map does not name
  comes back with the map.
- **A shard restored to an old moment serves old rows** if the map names it. That is what a restore
  is for.
- **One batch of a source's cleaning** can fall between its target's answer and a restore of that
  target. Those rows are in the target's history.
- **A row's version can come again after a restore,** on another value, where a shard runs an SDK before 0.19.3.
  And after a node's death, the version of a write with `durable: false` that was lost with it.
- **A clock** more than 31 s off could make the number of a change come again
  ([why](#what-the-keeper-checks)). The leases already need clocks within 1 s.
- **`check` cannot know a shard that nobody names.** Give it the number from the bucket.
- **The policy sees size only,** not load. An automatic split takes a map out of the `Shape(n)` route.
- **A range moved outside `setup`** costs a front that uses `Shape(n)` three calls, for good.

<!-- typescript: begin -->
### Classes in TypeScript

A shard, a keeper or a directory written in TypeScript does not compare incarnations. As long as
nothing is restored, its changes keep every row, as in Rust. After a restore:

- **Two shards may serve the same keys,** and nothing notices: the restored one goes on serving what
  its rows say.
- **A source may delete the only copy.** It takes "that change has ended here" for "my target has
  the rows" ([step 8](#a-change-step-by-step)). While `check` says `lost`, keep the hold.
- **A target may open an old copy,** since it asks nobody. <!-- 0.19.1 -->`repair` may open one with
  rows missing, if a deletion of it was cut off ([0.19.0](#a-change-step-by-step)).
- **A changed key may be missing in the copy.** If the target is put back by one page in the middle
  of a change, the source may not see it ([step 3](#a-change-step-by-step)).
- **The numbers of the keeper may come again.** <!-- 0.19.1 -->A clean `repair` does not prevent it
  ([0.19.0](#what-the-keeper-checks)).
- `repair` compares no keys with such a shard, and nobody can clear what it has aside.

What protects such a map is the older procedure. All of it, in this order:

1. Hold the map, and wait 31 s.
2. Choose a moment at least 31 s from any begin or end of a change, and **after** the last change
   that moved this shard's rows. Restore **one** actor to it.
3. Wait until it answers. Run `check`, then `repair`, **even if `check` is clean,** until `repair`
   has nothing left to do **and `check` is clean again.**
4. **Restore no other actor before that.** `repair` can end with a report that is not clean. If it
   stays so, keep the hold. The only restore that is allowed then is of the same actor, to another
   such moment. Why: with two parts put back before `check` is clean, an old copy on one can hide that
   another has the only new one. `repair` then deletes the new one, and `check` is clean.
5. Wait another 31 s before any next restore, that of the same actor too.
6. Lift the hold only when `check` is clean, and run `check` once more after that.

The details are in
[Back up and restore](../deploy/backup-and-restore.md#with-classes-in-typescript-or-an-sdk-before-019).
`wasmkeep actor restore` asks for `--accept-old-rows` there.

`Admin` in TypeScript makes the same calls as in Rust, and its `check`, `repair` and advice follow this
page. Over Rust classes that is all of it. It cannot add the checks that TypeScript actors do not
make.
<!-- typescript: end -->

### SDKs without these classes

The SDKs for Go, Python, C and Zig call the map and its operator, and have no `check` or `repair` of their own:
the operator is one component, built with the Rust SDK.
