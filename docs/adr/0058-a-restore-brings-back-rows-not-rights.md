# 0058. A restore brings back rows, not the right to act

- Status: accepted and built in 0.19: the host's part, and the shards, keepers and directories of the Rust
  SDK. Sharded maps stay a preview. **How it works now is in
  [Sharded maps](../protocols/sharded-maps.md)**: the rules, the messages, and each failure case with its test.
  This record keeps why it was decided, and what was tried and withdrawn.
- Issue: [#940](https://github.com/WasmKeep/wasmkeep/issues/940) for the host's part
- Amended 2026-12-26: [a restore of the whole app counts](#amendment-of-2026-12-26-a-restore-of-the-whole-app-counts)
  (0.20)
- Amends: [ADR 0049](0049-sharding-on-the-directory.md): what happens after a restore, and that a range that
  opens again asks the map first

## Context

An actor's database holds its rows, and what it may do with them. For a shard of a sharded map the second is a
row that says "I serve this range", and one that says "I am in the middle of this change". `wasmkeep actor
restore` rewinds both, and the actor cannot see that it happened.

One restore is enough. A split is long over, and the upper half of shard 0 belongs to shard 1. Shard 0 is put
back to before the split. It answers `200` to a write in the upper half, and so does shard 1. No rule about
splits stops that, since none is running. Nor does a rule that looks at the answers of *others* and concludes
that somebody was put back: each of them can have been put back too.

The way out is not a better guess. The actor has to **know**.

## Decision

**A restored member has its rows and no right to act on them.** It stores the incarnation that it last ran as,
and compares it with the host's in every event, before anything else. If they differ, it leaves everything: it
serves nothing and is in no change. It comes back only by the word of the map.

The parts had numbers, and code and tests name them by these:

| Section | Decision | Now in |
| --- | --- | --- |
| 1 | The host tells an actor its incarnation, and has a restored actor wait 31 s before it runs. For any actor, not for shards only. | [The host](../protocols/sharded-maps.md#the-host-an-actor-knows-that-it-was-restored) |
| 2 | A shard starts to serve only on the map's word, asked in the same event | [Who may serve](../protocols/sharded-maps.md#who-may-serve) |
| 3 | What a restored shard leaves, and what becomes of its change | [A shard that was put back](../protocols/sharded-maps.md#a-shard-that-was-put-back) |
| 4 | A keeper that was put back, or whose directory was, is not confirmed | [A keeper or a directory](../protocols/sharded-maps.md#a-keeper-or-a-directory-that-was-put-back), [whom a member believes](../protocols/sharded-maps.md#whom-a-member-believes) |
| 5 | `repair` lists what the map leaves behind before it does anything; what `check` promises | [Holding, checking, repairing](../protocols/sharded-maps.md#holding-checking-repairing) |
| 6 | What stays, and the frozen names | [The bytes](../protocols/sharded-maps.md#the-bytes) |
| 7 | Moving an existing map over: nodes first, then the SDK | [Back up and restore](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check), [upgrading to 0.19](https://github.com/WasmKeep/wasmkeep/blob/v0.26.1/docs/deploy/upgrading-to-0.19.md) |

## What was withdrawn, and why

The first answer was a set of rules about what *other* actors say: a target with fewer pages than the source
remembers was put back; a source that calls under another incarnation was. Each rule closed one schedule. A longer
search found the next, and each needed a case for "but that one was put back too". Under them, a shard served
what the map gives another in 671 of 5,295 combinations of moments.

| Built or decided | Why it went |
|---|---|
| Working out from another actor's answers who was put back | Above. Such a rule does not come back. |
| A target keeps a copy when another incarnation of its source calls, and remembers that it was put back itself (`kept`) | A restored member is in no change: nothing sets it any more. Never released |
| The keeper works out from its own record which change runs, and `repair` tells it of one that it forgot | It can die between the directory's commit and its own record, with no restore at all: old rows in 24 of 48 cases. The note in the map replaced it |
| The callee's incarnation in every call | Nothing is left for a late call to act on: 19,494 calls delivered again |
| "A source past its seal never serves again", as a reason | False: it serves again when its commit is refused. The rule now asks the map |
| The directory known by the version of its map | A map put back, repaired, and put back to a later moment goes forward: two shards served one range |
| A target, or the keeper, *wakes* the restored source by a call | Two chains of calls wait for each other. The model could not see it. The restore leaves an alarm instead |
| The keeper asks shard 0 whether the map has lived | The same: shard 0 asks the keeper in its first event. The caller of `setup` asks |
| A digest of each row in `repair`'s list | Two values can be made to share a weak one, and no SDK carries a strong one. The data is sent |
| Only the newest version compared, where the named shard has the whole range | A shard put back *earlier* that has taken writes since lacks rows under its newest version |
| A change's number raised past the known ones only | A number that everybody who knew it was put back from came again. Past the clock too |
| The advice for a range that is lost names the map's shard | If the map is older than the change, that shard took no part in it. The source says whom it gave the range to |
| `repair` ends the copy at the target first, then the change at the source | Cut off between the two, an older source took "ended" for opened, and deleted the only rows. The source ends first, with `forget` |

**Found by building it, not by the model:** a listing, and the keeper's own alarm, did not compare, since in the
model the first event was always another. The keeper was never told who called it. And a repair that keeps an older
map takes healthy shards out of service, which the reports called right. That was seen only when an operator's way
was followed to its end.

## Alternatives

- **A mark where a key was deleted,** so that `repair`'s list need not stop for it. At a thousand deletes a second
  and seven days, some 600 million marks. A time of a few hours, or marks only while a copy is aside, would cost
  much less. Not now.
- **The shard holds itself after a restore,** and an operator lifts it. Simple and safe, but 463 of 1,200 histories
  served again with no operator, against 1,190.
- **Refusing any restore that is not held.** The host does not know what a map is.
- **A barrier in the host over every actor of a map.** It would close what stays open for one batch, which `check`
  reports.
- **Dropping the target's half copy on its source's word.** Safe over 201,600 histories, but it wins back only 36 of
  the 86 cases that the target loses, for one more call and one more place that deletes rows.
- **A deploy that refuses an SDK that the nodes are too old for.** In Rust the section of a library is linked into
  every actor that uses the SDK, sharded or not.

## What was run

The model runs the real handlers over simulated storage, calls and time. Every kind of walk asserted what `check`
promises. In more than 250,000 histories and combinations no row was lost without a line that says so, and no range
had two servers. Each rule that a search guards was taken out once, and that search then failed.

| Walk | Size |
|---|---|
| Random histories: 14 kinds of restore, up to three times; calls lost, late, repeated; actors dying | 21,000 |
| The same with an operator who does the wrong things; with a policy; with both | 25,200 |
| Every combination of the steps that each actor was ever at, held and not | 56,544 |
| One or more put back, once or twice, in every order; the directory with a member; the whole map twice | about 74,000 |
| One actor stopped once, at every third of its first 60 calls and statements | 36,072 |
| Every call ever sent to an actor, once more just after its restore | 20,762 |
| An operator who follows the advice to the letter | 7,014, of which 25 were left to the operator |
| Beside the released 0.18.1, each actor with the new code at its own moment | 20,000 |

**The price: a restore that nobody attends to costs availability, never rows.**

| Put back, with no hold, during a split or a merge | Served again with no operator, of 1,200 |
|---|---|
| The source, once | 1,115 |
| The target, once | 979 |
| Both, up to twice each | 789 |
| The keeper or the directory, once | 972 |
| The source, and the keeper or the directory | 638 |

After each change of what members say to each other, run the mixes beside a released SDK again:
`scripts/released-sdk.sh TAG`.

## Consequences

- One more durable write and two more questions for each change; one question for each restored range; one small row
  for each member; about 31 s for each restore. A client's request costs nothing more.
- **The closed window of a split is no longer bounded by the source alone.** A source that gives up asks the map
  first. If the keeper, the directory or the bucket does not answer, the range stays closed.
- Every fact that one actor keeps of another must be compared by something that a restore does not bring back. A new
  one needs its line in [the list](../protocols/sharded-maps.md#whom-a-member-believes).
- This is searched, not proven. What the model cannot see is in
  [Known limits](../protocols/sharded-maps.md#known-limits).
- Classes written in TypeScript do not follow these rules, and are protected only by the older procedure. From 0.22 the
  TypeScript SDK has none, so every map that is built with 0.22 follows them. Those that are deployed run on as they are:
  the way out is [one deploy](../kv-and-queues.md#from-the-typescript-classes-to-the-components).

## The known ways to lose writes, case by case

[#835](https://github.com/WasmKeep/wasmkeep/issues/835) collected them. **Rust** is a class built with the Rust SDK of 0.19 or
later, a release's components included. **TypeScript** is one built with an SDK from 0.19.1 to 0.21, the last that has them;
what is open there stays open, and only the
[older procedure](../deploy/backup-and-restore.md#with-classes-in-typescript-or-an-sdk-before-019) avoids it. Rust classes
from before 0.19 do not follow these rules either.

| Case | Rust, since 0.19.0 | Test | TypeScript |
| --- | --- | --- | --- |
| #835: a source empties its target's copy that is ahead of it, after the lift | Closed: a source that was put back is in no change, and `repair` sets the copy aside | `a_source_behind_a_target_of_a_later_round_is_cancelled_not_committed` | Open without the procedure |
| #836: the same with no hold, by a reset or a cancel | Closed: the same, and a `reset` or `drop` from before the restore is refused | `restores_with_no_hold_cost_no_row_and_end`, `histories_with_any_restores_lose_no_row`; under a hold `a_reset_on_its_way_across_a_restore_deletes_nothing_under_the_hold`, `a_drop_on_its_way_across_a_restore_deletes_nothing_under_the_hold` | Open |
| #919: a source put back beside a target that has opened; both serve | Closed: it serves nothing until the map names it, and its change ends | `one_restore_at_each_step_ends_without_an_operator`, `a_source_does_not_serve_beside_a_target_that_does_not_know_of_its_restore` | Open: both serve |
| #920: a target put back during the copy misses a page whose answer was lost | Closed: it is in no copy any more, and pages are counted by their number | `a_target_put_back_behind_the_copy_is_copied_again` | Closed in 0.19.1 |
| #922: a late reset empties a target that was put back | Closed: a target that was put back obeys no call of the old change | `a_late_reset_and_its_pages_take_nothing_from_a_target_put_back` | Open |
| #930: a restored source deletes the only copy of a range that it once gave away | Closed: "ended" proves nothing; its rows go aside | `a_source_put_back_into_its_cleaning_deletes_nothing_on_an_end` | Closed in 0.19.1, between shards that both have it |
| #932: a page is put on another copy of the same length, and `check` is clean | Closed: a page names the one before it | `a_page_is_never_put_on_another_copy_of_the_same_length` | Open |
| #943: `repair` after several parts were put back deletes the newest copy | Closed: the source keeps it until its target has it, and `repair` lists what the map leaves behind | `a_repair_deletes_no_copy_that_its_target_does_not_hold`, `several_actors_put_back_under_one_hold_lose_nothing` | Open: one part at a time |
| #929: `check` in Go, Python, C and Zig names less than Rust's | Gone: since 0.20 they have no `check` of their own, and call the map's operator | | The operator too |

Later releases mended the operator's part: 0.19.2 a `repair` that kept an older map without showing the rows it left behind
first, and 0.20.2 one whose cancelled change could reach the map late. So use the operator, or `wasmkeep map repair`, of the
release that you run.

**What a restore still does,** and is not in this list: it takes back what the restored part had written since that moment.
If a target is put back to before it opened, after its source began to clean, some rows are only in its history: `check` says
`lost` or `stale`, `repair` refuses, and the advice says how to put it forward again.

## Amendment of 2026-12-26: a restore of the whole app counts

`backup restore` copies histories as they are, and renews the app's epoch. An actor of the restored app then had a
new scope, and the count of the backup, mostly `.0`. Whoever had stored the old value saw the difference. Whoever had
stored nothing, since the backup is older than the code that stores it, read `.0` as "never restored", and gave
numbers again or served ranges that it no longer had.

**The restore says what it brought back,** in one object, `state/<tenant>/<app>/restored-to`: its id, its time by the
bucket's clock, and G, the highest generation in the histories that it copied. It is written right after the
generation floor, on every run of the restore, since a resumed one can clear the app's state again. A node reads it
once, when it starts: no restore ends while a node of the app runs.

**An actor whose history ends at or below G was put back and has written nothing since.** That is exact: every holder
after the restore starts above G. Its next holder begins a new life with the count 1, and writes the restore as the
actor's last (`operator_restore`, `restore_counted`), as an `actor restore` does. That is in the hold's first upload,
also if the host writes without running the actor, and in the bucket (or on the witness) before the actor runs. From
then on its history ends above G. Lost with the node, it is done again.

- **Nothing is uploaded before the count.** A hold that comes to an upload first, by whatever way, is refused and given
  up: an error that is seen, and not a restore that nobody notices any more.
- **Why every holder starts above G.** The restore leaves no ownership record. An actor's first one after it is above
  the generation floor, which is at least G + 1 and is written before this object; each later one is above the last.
- **A node that starts during a restore** can read the object of before, or none. It serves no actor with that: it takes
  none until a check under its valid lease finds no fence, and the same `restored` as when it prepared its files. A
  node that prepared them before the restore finds another one and stops; one that would prepare them during it is
  refused.
- **No wait of 31 s:** the restore has waited for the app's nodes already.
- **An actor that had ended before the backup counts nothing.** It has no life that anybody could hold numbers of.
- **Not seen,** and as before: an actor created after the backup, or deleted and used again after it, and used once
  more after the restore. It is a new one, at `.0`, and gives its first numbers again. So does a restore by an older
  `wasmkeep`, and an actor that a node of 0.19 runs first.
- **The generation floor does not serve for this:** removing ended actors raises it past living ones.
- **Not chosen: the app's epoch in every database.** It would also find the actor that a 0.19 node ran first, if it had
  recorded an epoch before. That needs one more value in every database, and does not help with old backups.
- **It goes with the app's state:** `app delete` removes it, and `deploy --recreate` is refused while it is there.
- **Every sharded map of the Rust classes waits for its repair,** also from a backup from before 0.19, where a shard with nothing
  stored served at once.
