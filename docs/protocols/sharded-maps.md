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

**Two implementations.** The rules here are those of the Rust classes. Shards, keepers
and directories written in TypeScript move ranges in the same way, but after a restore
they [do not know that they were put back](#classes-in-typescript).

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
- **One change at a time** for each map. The keeper grants it, and answers `409 busy` to
  any other.
- **A shard number is never used twice.** A shard that gave everything away stays, owns
  nothing, and refuses everything.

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
| `503 closed` | The range is on its way | Waits 50 ms, doubling to 800 ms, for 10 s in all |
| `503 held` | An operator holds the map | Reports it to the app |

**The one rule for starting to serve:**

> A shard starts to serve a range, or serves it again, only if the keeper, asked in that
> same event, says that the map names this shard for the whole of it, and that no change of
> that range runs but the one whose copy it opens now.

No earlier answer, no clock, no other shard and no report stands in for this question. It
is asked by a target that opens, by a source that serves again after it gave up, by a
restored shard, by a step of `repair`, and by `clear_aside`. Without an answer the range
stays closed, and the shard asks again, once a second at most.

There is one exception, for the operator: `clear_aside` with `Reopen`, on a held map, when
no complete copy is left where the map points. The shard first asks every other shard
whether it serves any of the range.

A shard that restarts from its bucket, and was not restored, goes on with what its rows
say. That is not a start.

**A name alone is not enough.** A merge may have been committed whose newer rows are still
at the source. So the directory notes each change, with its range, source and target, in the
transaction that makes it. The keeper has the note removed when the change ends. With each
answer the keeper says: no change runs; this change runs; or not known. "Not known" counts as
if one ran.

## A change, step by step

The source drives it, from its alarm. Each step can be repeated.

| Step | What happens | What is durable then |
| --- | --- | --- |
| 1. `asked` | The source notes what it was asked for | The wish, at the source |
| 2. Grant | The keeper checks the map, gives the change a number, picks the target | The grant, at the keeper |
| 3. `copying` | The source sends the rows in pages. It goes on serving. Each write goes into a list of changed keys (`delta`), in the same transaction. Then it sends those keys. | Each page, at the target |
| 4. `closed` | When the last changed keys fit one page, the source stops serving the range (**the fence**) | The fence, at the source |
| 5. Seal | The source sends the last page. The target says that it has all. | The sealed copy, at the target |
| 6. `committed` | The keeper changes the directory's map | The map |
| 7. `open` | The target asks the map, and serves | "Serving", at the target |
| 8. `cleaning`, `finishing` | The source deletes the rows, 4,096 at a time, and the change ends | |

Steps 4 to 7 follow each other at once. While they run, nobody serves the range.

**Every step waits for the bucket.** A step that rests on a fact begins only after
`storage.flush` said that the bucket has it. This is so in every class, also in one that is
`batched` or `peer-held`.

**What each part guarantees:**

- *The fence is durable before the last page leaves.* So a source that restarts refuses the
  range too, whatever the map says.
- *Nothing leaves the source that the bucket does not have.* It flushes before each page.
- *The target applies each page once, in order.* It answers how many it has, and the random
  id of the last one. The target's answer is the only record of how far the copy is.
- *A key leaves the list of changed keys only when the target names the page that carried it.*
- *The source deletes only after the target answered its own `open`,* which names this very
  copy: the change, the range, the round and the last page. Each batch asks again.

**A page** has at most 4,096 rows and 1 MiB, or one larger row alone.

**The copy makes room.** After a page the source waits three times as long as the page took,
5 s at most, so that requests for the ranges it keeps are served in between. It does not wait
while the changed keys need more than one page, nor from the fence on.

### When something does not answer

| Situation | What happens |
| --- | --- |
| Any node of the change dies | Another node takes the actor, and the source's alarm goes on from the last durable step |
| No seal within 5 s of the fence | The source asks the map, serves the range again, and tries later. This is a new **round**: a late seal of the old round counts for nothing. |
| After the seal | The source does not serve again by itself. The map may already name the target. |
| The directory refuses the commit | The change is undone. The source asks the map, then serves again. |
| Writes come faster than the copy | `status` says `stalled` after 5 minutes. After an hour the source gives up. |
| `cancel` | Accepted until the source has seen the seal |

These times are settings of the class (`close_budget_ms`, `stall_after_ms`,
`give_up_after_ms`).

**How long is the range closed?** For four or five waits on the bucket: less than a second
when everything answers. Nothing bounds it when the keeper, the directory, the target or the
bucket does not answer. Then the range is unavailable, and never served twice.

### What the keeper checks

- **A grant** is refused if the directory runs older code that keeps no note.
- **A commit** needs the map, read in that event, to give the source the very entry that it
  asked for, and for a merge the same neighbour. The version alone is not enough: after a
  restore it can come again, with other entries.
- **Before it ends a grant that was not committed,** for a source that was put back, or in a
  `repair`, it has the directory *shut the change out*. The directory says whether the change
  was made. If not, it raises the map's version, so that a late call of that change meets a
  conflict.
- **The number of a change never comes again.** After a restore, the next number is set past
  every number that a shard knows, and past the clock in milliseconds.
- **An answer waits for the bucket:** what it rests on is flushed first.

## Reading and writing through a map

A client finds the shard in one of three ways. A wrong guess costs calls, never a wrong
answer.

| Route | Calls | For |
| --- | --- | --- |
| `Shape(n)` | 1; 3 after a miss | A front. It computes the shard from the number of entries. Only for a map that `setup` alone has built. |
| `Snapshot` | 1; 3 after a miss | An actor that keeps the map in memory |
| `Directory` | 2 | A caller that keeps nothing. Every request goes through one actor. |

- **A key's version** is never used twice in a shard, and a move carries the counter along. So
  a compare-and-set on a version from before a move still loses.
- **A listing** asks every shard. It is accepted only if the answers cover the whole space
  once. It is not one moment across shards.
- **No operation spans two keys.**

## A map that splits by itself

Off by default. With `Admin::auto(policy)` the keeper reads the size of every shard, and asks
for one split or one merge as an operator would.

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
| `max_numbers` | 4 times `max_shards` | It stops when shard numbers reach this: each reading asks all of them |

`merge_below` may be at most half of `split_above`. So a split is not merged back.

**It stops when something is not as expected, and says why:** the map is held (`held`), a
reading finds what `check` would report (`check`, `rewound`), three readings in a row had no
answer (`silent`), one key has all the bytes (`one key`), a shard refused three times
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
2. A restored actor answers `503` for those 30 s and the largest skew of the clocks. The wait
   is written into the restored data, so the next holder keeps it too.

A restore begins only when every node of the app announces `incarnations` and `restore-wait`,
and has done so for long enough that no call without the value can be on its way (41 s). Not
covered: a client's own request sent before the restore, and whatever the actor sent out of the
platform.

## A shard that was put back

A restore brings back a shard's rows, and also a row that says "I serve this range". That may
be long over. So:

> **A restored shard has its rows, and no right to act on them.**

Every shard and the keeper store the incarnation that they last ran as. They compare it with
the host's in every event, before anything else. If it is the same, that is all. If there is
none, they answer `503`. If it differs, they were put back, and leave everything in one
transaction, without a call to anybody:

| What the shard has | Becomes |
| --- | --- |
| A range that it serves, or had fenced as a source | `closed`: whole, as of the moment of the restore |
| A range that it had begun to clean | `aside`: some rows are gone |
| A copy that it was receiving | `aside`: some rows never came |
| Its part in a change | Gone, unless it is a target that had opened: its source waits for that answer |

Then it asks the keeper for each closed range. What the map gives it, it serves. The rest goes
aside.

**Aside** means: the rows are kept, and nobody is served from them. The SDK never deletes them.
An operator exports them, and clears them with `clear_aside`.

### What becomes of the change

The partner is not told. It asks the keeper, a target once a minute.

| Put back | How it ends |
| --- | --- |
| The source, before the commit | The grant ends. The source serves again. The target's copy goes aside. |
| The source, after the commit | The target opens its sealed copy, or has opened it, and ends the change. The source's rows stay aside. |
| The target, before it opened | The copy starts again. The half copy is aside, and in the way until the operator clears it: `check` says `blocked`. |
| The target, to a moment when it had opened | It opens the same copy again, and the change ends |
| The target, to before it opened, after the source began to clean | **The operator's.** Those rows are only in the target's history. `check` says `lost`, and `repair` refuses. |

If a fenced source hears that its target has opened, it asks the map. If the map gives it none
of the range, it sets its rows aside and ends the change. It deletes nothing.

**The restore sets an alarm.** A restored actor that nobody calls would not run, and the change
would wait for it for ever. So the restore sets the actor's alarm to the moment of the restore,
if it is a shard or a keeper. The host knows them by their tables. A class of your own around
the shard's handlers must set its own alarm again at each run.

**No member calls the one that it waits for.** An actor runs one event at a time. Two chains of
calls that wait for each other stand still for 30 s, and nobody refuses them.

## A keeper or a directory that was put back

The keeper then is **not confirmed**. It answers `503` to every question about a right or a
change. Shards that were not restored go on serving. No change runs. Only `repair` confirms it.

It is not confirmed if:

- its own incarnation differs from the one that it stored;
- the directory's differs from the one that a `repair` confirmed, or the directory gives none.
  The map's version does not tell: a map put back to a later moment goes forward, as if by a
  change;
- it was set up over a map that has already lived.

**A map that has lived** has another version than 1, more than one entry, or a shard 0 that says
so. The keeper does not ask shard 0, since shard 0 may be asking the keeper. So `setup` has two
steps. The first stores nothing, and answers `409`: ask the first shard. The caller asks shard 0
and calls `setup` again with its answer. `Admin::setup` does this by itself.

## Holding, checking, repairing

**The hold.** The configuration value `WASMKEEP_SHARD_HOLD` names maps, separated by commas, or
`*`. A held shard answers `503 held` to requests for keys, and takes no step of a change. The
keeper is never held. Set it by a deploy, never in one node's own file: a node without it would
serve.

**`check`** reads every shard, the keeper and the map. It needs the highest shard number, from
`wasmkeep actor list TENANT/APP CLASS --map MAP`: a restored map may not know its newest shard.
When it says clean, this holds:

> Every range is served by the shard that the map names, and by no other, or moves in a change
> that a line names. Wherever another shard has a newer row, a line names that shard and the
> range. Nothing is half done that no line names.

It says nothing of rows that only a history or an export has.

**`repair`** refuses if a shard does not answer, if the highest number is too low, or if a range
is `lost` or `stale`. Then, in this order:

1. **It lists the rows that the map would leave behind, and stops.** For each range it compares
   the shard that the map names with every other that has rows there, key by key: missing, older,
   or the same version with another value. It goes on only when it is called again with that very
   list (`repair_accepting`).
2. Every shard that serves what the map gives to another sets that range aside.
3. The keeper's numbers are raised, and the keeper is confirmed.
4. The restored shards come back by themselves. Changes that were cut off are finished or
   cancelled. A range that one shard serves and the map gives to another is moved there by the
   steps of a change.

Each step names the incarnation of the shard as it was read. A shard that was put back since
refuses it.

**An older map over healthy shards.** If only the directory was put back, `check` first gives the
command that puts it forward again, with nothing lost. This works for as long as the bucket keeps
the history: an hour by default.

**What `repair` cannot tell:** a key that a client deleted looks like one that is missing. And
versions do not say which write came last, since each shard counts its own. Export and compare
before you clear anything.

## Whom a member believes

Another actor may be restored after it said something. So everything that one keeps of another is
compared by something that a restore does not bring back, or it is not kept.

| Who keeps what | Compared by |
| --- | --- |
| Any: who it is itself | The host's incarnation |
| A shard: whom the map names | Not kept. Asked in the event. |
| A source: how far its target is | Not kept. Said anew in each answer. |
| A source: that its target has the copy, before it deletes | The copy's own random name |
| A target: its source | The incarnation, with each call. An older one is refused. |
| A shard: the changes it has seen and ended | A number that never comes again |
| The keeper: the directory | The incarnation, and the version |
| The keeper: the source of its grant | The incarnation, stored with the grant |
| The keeper: the map that a change was asked for | The version **and** the entries |
| `repair`: every shard, the keeper, the directory | The incarnation, in each step |
| The operator: the list of newer rows that was accepted | The incarnations of both shards |
| A client: its copy of the map | Only a hint. The shard decides. |

**A new fact of this kind needs its line here.**

These rules guard a deletion, and stay for that reason:

- a target that answers with fewer pages than it had confirmed gets the copy again from the start;
- a target refuses an older incarnation of its source;
- a `reset` names the copy that it empties, a page names the page before it, `open` names the copy;
- "ended" proves nothing to a source that cleans.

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

| The late call | Why it does no harm |
| --- | --- |
| The keeper's change of the map | Its grant ends only once the directory has shut it out |
| The keeper's note, after the change ended | Removed at the next question |
| `commit` of a source that was put back since | Made, if the keeper has not heard of the restore: the source then learns that it runs. Refused otherwise. |
| `begin` of such a source | Its next call ends the grant |
| `page`, `reset`, `drop`, `open` | Each names its change and its copy. An older incarnation is refused. |
| `raise`, a step of `repair`, `aside` | Only under the hold, and only for the incarnations that were read |

## The bytes

The calls go to paths under `wasmkeep-shard/v1/`. That prefix is frozen: a caller of any SDK
reaches a shard of any other. Numbers have 64 bits. Texts have a length in front. **A reader
ignores what follows the fields that it knows.** Another meaning needs a `v2`.

- `404` means "I do not know that question". "No such change" is a `409`. `503` is asked again.
- What a newer keeper adds to `status` goes only to a caller whose body asks for it.
- A refusal `409 moved` has the map's version, and the shard that the range went to if the caller
  sent `x-wasmkeep-shard-hint: 1` and the shard knows it.
- Every answer about a key has the header `wasmkeep-shard-version`: the version of the range that
  served it.

The vector files are the authority. They are in `crates/wasmkeep-sdk/src/shard/`:

| File | What it fixes |
| --- | --- |
| `wire-vectors.txt`, `wire-019-vectors.txt` | The bodies of all messages |
| `check-vectors.txt`, `client-vectors.txt` | Serve or refuse; what a client does then |
| `page-vectors.txt`, `step-vectors.txt` | What a target does with a page; a source's next step |
| `shape-vectors.txt` | The cuts of `setup`, and the shard of a key |
| `incarnation-vectors.txt` | What a restored shard leaves |
| `report-vectors.txt`, `advice-vectors.txt`, `older-map-vectors.txt` | What `check` says and advises |
| `repair-vectors.txt`, `repair-019-vectors.txt`, `aside-vectors.txt` | The plan of `repair`; what may be cleared |
| `policy-vectors.txt` | What the policy decides |

**Names that others rely on, and that must not change:**

| Name | Who relies on it |
| --- | --- |
| Tables `wasmkeep_shard_keeper`, `wasmkeep_shard_meta`, `wasmkeep_shard_ranges` | The host: for the alarm of a restore, for idle limits, and to refuse `actor delete` of a part |
| Column `own` of `wasmkeep_shard_life`, table `wasmkeep_directory_note` | `wasmkeep actor restore`: it asks where a member does not follow these rules |
| `WASMKEEP_HOST_INCARNATION`, its prefix, the form `<scope>.<n>` | Every SDK, and any app |

## Failure cases

The model runs the real handlers of shards and keeper, over simulated storage, calls and time. It
is in `crates/wasmkeep-sdk/src/shard/model*.rs`. "Node" marks a test on real nodes. Each rule was
also taken out once, and the search then failed.

### Changes

| Case | What happens | Test |
| --- | --- | --- |
| The source, the target or the keeper dies, at every step of a split | The change ends; no key lost or served twice | `split_kills_of_the_source`, `split_kills_of_the_target`, `split_kills_of_the_keeper` |
| The same in a merge | The same | `merge_kills_of_the_source`, `merge_kills_of_the_target`, `merge_kills_of_the_keeper` |
| Calls lost, late, repeated, in any order | The same | `random_schedules` |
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
| The newest rows are where the map does not point | Listed before anything is done | `the_list_says_which_keys`, `a_last_write_with_the_lower_version_is_told` |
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
- **A row's version can come again after a restore,** on another value.
- **A clock** more than 31 s off could make the number of a change come again. The leases already
  need clocks within 1 s.
- **The policy sees size only,** not load. An automatic split takes a map out of the `Shape(n)` route.
- **A range moved outside `setup`** costs a front that uses `Shape(n)` three calls, for good.

### Classes in TypeScript

A shard, a keeper or a directory written in TypeScript does not compare incarnations. After a
restore, two shards may serve the same keys, and nothing notices. What protects such a map is the
older procedure: hold it before any restore, then `check` and `repair`
([how](../deploy/backup-and-restore.md#with-classes-in-typescript-or-an-sdk-before-019)). A Rust
keeper over a directory written in TypeScript is never confirmed, and no change begins there. A keeper
written in TypeScript runs no policy. `Admin`
in TypeScript follows the rules of this page. The SDKs for Go, Python, C and Zig have `check` and
`repair` at most, and refuse to repair where a keeper is not confirmed.
