# 0058. A restore brings back rows, not the right to act

- Status: accepted. Section 1, the host's part, is built (0.19). Sections 2 to 7 are built in
  the Rust SDK for 0.19, and for operators in TypeScript ([section 7](#7-moving-an-existing-map-over)).
  Sharded maps stay a preview.
- Issue: [#940](https://github.com/WasmKeep/wasmkeep/issues/940) for the host's part.
- Amends [ADR 0049](0049-sharding-on-the-directory.md): section 9 (after a restore), and
  section 5, where a range that opens again asks the map first.
- **[The notes](0058-notes.md)** beside this record have the rest: how it was found, the rules
  that were withdrawn, the messages byte by byte, the runs, and the alternatives. This record
  is what holds. Where the two differ, this one is right.

## Context

An actor's database holds its rows, and what it may do with them. For a shard of a sharded map
the second is a row that says "I serve this range" and one that says "I am in the middle of this
change". `wasmkeep actor restore` rewinds both, and the actor cannot see that it happened.

One restore is enough. A split is long over, and the upper half of shard 0 belongs to shard 1.
Shard 0 is put back to before the split. It answers `200` to a write in the upper half, and so
does shard 1. No rule about splits stops that: none is running. Nor does a rule that looks at the
answers of *others* and concludes that somebody was put back, for each of them can have been put
back too. The way out is not a better guess. The actor has to **know**.

### Words

- **Map**: the list of ranges, each with the shard that has it. The **directory** is the actor
  that keeps the list. The **keeper**, one per map, is the actor that changes it and answers for it.
- **Member**: a shard or the keeper. The directory is not one: it has no rights to lose.
- **Change**: a split, a merge, or a repair's move. The **source** gives a range and the
  **target** receives it, in pages. The source *fences* the range and *seals* the copy; the
  keeper *commits* the change in the directory; the target *opens* the range; the source *cleans*
  its rows.
- **Incarnation**: the host's name for a stretch of an actor's history that no restore and no
  delete cut: `<scope>.<n>`, with `n` the restores so far.
- **Hold**: a configuration value under which a map answers no client while an operator works.
- **Aside**: a range whose rows a shard keeps and does not serve. An operator exports them and
  clears them.

## Decision

**A restored member has its rows and no right to act on them.** It stores the incarnation that it
last ran as, and compares it with the host's in every event, before anything else. If they differ
it leaves everything: it serves nothing and is in no change. It comes back only by the word of
the map.

## 1. The host: a contract of its own

For any actor that must not act on a restored past, not for shards only.

### 1.1 An actor can read its own incarnation in every event

`env.get("WASMKEEP_HOST_INCARNATION")` answers it: one value for the whole event, the one under
which its writes commit. The whole prefix `WASMKEEP_HOST_` is the host's; configuration and
secrets refuse such a name. **Not known is `none`**, never an empty or a made-up value: on a node
before 0.19, on the front, before the first `on-init` is recorded, and after
`delete-self-durable`. A reader cannot tell an old node from a new actor by it, so `none` must
never mean "go on".

`<scope>.0` was never restored, `<scope>.<n>` was, `n` times. A failover, a move, an upgrade and a
deploy change nothing. A delete, `deploy --recreate` and a whole-app `backup restore` give a new
scope. **A rewind that is not the host's is not seen**: objects of the bucket or a data directory
put back by other means bring the old value back too.

### 1.2 A restored actor runs once nothing sent in its past can still start

A call that an actor sent just before it was put back would reach the others as an ordinary call.
Two rules keep it out:

- **(a) A node does not start an event for a call older than 30 s** (`FORWARD_TIMEOUT`), by the
  time in the call's signature. The sender has given up by then.
- **(b) A restored actor waits W = 31 s before its first event**: those 30 s and the largest
  clock difference that leases tolerate. Until then it answers `503` with the seconds left, and
  its alarms wait. The wait is a mark in the restored data, so whichever node holds the actor
  next keeps it.

A restore starts only once every node of the app announces that it does (a), by the word
`restore-wait`. Not covered: a client's request sent before the restore, and what the actor sent
out of the platform.

The restore of a member of a held map names what the command saw of it: `hold <seq> <part>`. The
request can wait up to 50 minutes, and the node compares both before it closes a socket and again
just before the replacement, in the actor's own queue. If either differs it refuses, and replaces
nothing.

- `seq` is that of the app's `current`: a hold lifted meanwhile lets a split move the rows.
- `part` is what the member has been through, by its own database: a shard's `seen`, `ended`,
  `asks` and the record of its change, the keeper's counters, the directory's version, and its
  incarnation. A repair moves rows, and changes the directory, **under** the hold. Not the head of
  the history: the alarm of a held shard moves that every ten seconds. The TypeScript SDK keeps
  the same tables. A column that an older SDK lacks stands as `?`, and the command warns.

Not seen: a hold that a node's own `--env` lifts, and a `clear_aside` with `Drop`. It asks the
shard that serves the range who it is, and deletes the other copy; if a restore of that shard
waits, it can then go back to a moment without those rows. The command and the guide say to run
none until the restore is done.

### 1.3 The callee's incarnation is not in the contract

A caller could name the incarnation that it means to reach. It is not needed: a member that has
left everything has nothing that a late call can act on.

## 2. Who may serve: one rule

> **A shard starts to serve a range, or serves it again, only if the map, asked of the keeper in
> that same event, names it for the whole of what it opens, and no change of that range runs but
> the one whose copy it opens now.**

No earlier answer, no clock, no other shard and no report stands in for that question. One
function alone writes `serving`, and takes a value that only the asking can make. Every start goes
through it: a target that opens, a source that reopens or gives up, a restored shard, a step of
`repair`, and `clear_aside`. If the keeper does not say, the range stays closed and is asked for again.

**The one exception is the operator's**: `clear_aside` with `Reopen`, for a range that the map
gives to another shard when no complete copy is left there. The map is held, and the shard asks
every other shard first whether it serves any of it.

A shard that dies and comes back from its bucket in the same incarnation serves what the bucket
says. That is not a start.

**The map notes the change that runs.** A name alone is not enough. A merge back to shard 0 has
just been committed, and shard 0 is put back to before the split: the map names it, and shard 1
has the newer rows. So the directory writes each change's number, range, source and target in the
transaction of the change, and the keeper has the note taken out when the change ends. With each
answer to `named` the keeper says one of three words: *ended*; *open*, with the change; or *not
known*. A shard does not serve a range that an open note covers, unless it is the target that
opens it now. **A missing word is "not known"**, never "no change".

## 3. A shard that was put back

The comparison is made in every way in: a key, a listing, the alarm, a call of the map's own. It
sits *inside* the functions that say whether a shard may serve (`admit`, `serving`,
`served_version`), which apps with a store of their own call too. The same value costs one
comparison, no call and no write. No value: `503` to everything, and nothing is stored. Another
value: the shard leaves, in one transaction and with no call to anyone.

| What it has | becomes |
|---|---|
| a range it serves, or had fenced as a source | closed: whole, as of the restore's moment |
| a range it had begun to clean | aside: some rows are gone |
| a copy it was receiving | aside: some rows never came. Once they are cleared, that change may send them again |
| the row of its change | deleted, unless it is a target that had *opened*: its source waits for that answer |

Then it asks the map for each closed range: served, or aside, part by part. One that never stored a
value and was restored at some time asks the keeper first; if the keeper has older code, it goes on
as before.

### Who ends the change that it left

It leaves without a word, and its partner asks the keeper. The keeper stores with each grant the
incarnation of the source, and a target asks once a minute what became of its change (`fate`).

| Put back | What happens |
|---|---|
| the source, before the commit | the grant ends, the source serves again, the target's copy goes aside |
| the source, after the commit | the target opens its sealed copy, or has opened it, and ends the change. The source's rows stay aside |
| the target, before it opened | the copy starts again from the first page. The half copy is aside and in the way until the operator clears it: `check` says `blocked` |
| the target, to a moment when it had opened | it opens the same copy again on the map's word, and the change ends |
| the target, to before it opened, once the source had begun to clean | **the operator's**: those rows are in the target's history only. `check` says `lost`, and `repair` refuses |

A fenced source whose target answers that it has opened asks the map in the same event. If the map
gives it none of the range, it sets its rows aside and ends the change. It deletes nothing, so
whichever of the two has the newer rows, both keep theirs.

### The alarm

**A restored actor that nobody calls does not run by itself, and a change would then wait for it
for ever.** So the restore sets an alarm in the very segment that replaces the database, for the
moment of the restore, unless there is an earlier one. After its wait the actor runs once,
compares, leaves, and sets the alarm that its own work needs. **A later alarm is replaced, also one that the app set**: a class
of your own around the shard's handlers has to set its alarm again at each run.

- Only for a shard or a keeper of a map, which the host knows **by its tables**
  ([section 6](#frozen-names)), never by a class's name. An ordinary actor's alarm is not touched.
- The alarm's entry in the bucket's index is written before the segment is, and the restore is
  reported done only after both. It does not depend on the node that did it.
- An alarm that comes early is harmless, also to code before 0.19: the handler finds nothing due
  and sets its own time again.
- **It replaces a later alarm**, for an actor has one. The SDK works out its next time at each run,
  so nothing of its own is lost. An app that sets an alarm of its own in a class of a map, beside the
  SDK's handler, has to do the same: after a restore its handler runs early, and must set its time again.

**No member calls the one it waits for.** A target must not wake its source, nor the keeper: an
actor runs one event at a time, two chains of calls that wait for each other are refused by
nobody, and both stand still for 30 s.

## 4. A keeper or a directory that was put back

**A keeper is *confirmed*, or it answers `503`** to every question that a right or a change rests
on (`begin`, `commit`, `end`, `named`, `fate`). Shards that were not restored go on serving; no
change runs. Only `repair` confirms it. It is not confirmed if

- it was put back itself: its own incarnation differs;
- its directory was: the directory says its incarnation with `named`, and the keeper stores the
  one that a `repair` confirmed. The version of the map does not tell: a map put back to a later
  moment goes forward, as if by a change;
- it was set up over a map that has lived ([below](#setup-in-two-steps)).

A directory with older code is known by its version only: no change begins there, and no keeper is
confirmed there. That holds for good if its class is written in TypeScript; `check` says
`old-directory`, which does not block.

**What a commit needs.** The map, read in that event, gives the source the very entry that it asked
for, and for a merge the same neighbour. The version alone comes again after a restore, with other
entries.

**A grant that is not committed ends for a restored source only once its change cannot come any
more.** The keeper asks for the change in an event, and the keeper can give up waiting, or that
event die with its node, while the call is still on its way. If the source then came back, served its range again and took writes, the late
call would give the range to a target without them. So before the keeper ends such a grant, for the source or
for a `repair`, it has the directory *shut the change out* (`fence`): the directory says whether
it was made, and if not, moves the map's version on, with the same entries. A change names the version
that it was asked at, so this one meets a conflict however late it comes. It is one answer to both
questions, since between two the change could be made. Until it comes, the source gets `503`. A
move of a `repair` changes no map, so its grant ends without that. A directory before 0.19 does not know the question: then the grant ends only by a `repair`, under the
hold, where such a call is too old to start.

**The number of a change never comes again.** `raise`, the step of `repair` that confirms, sets the
next one past every number that a shard knows *and past the clock* in milliseconds. This rests on
clocks that differ by less than the 31 s of the wait; leases allow 1 s.

**An answer waits for the bucket.** `named`, `fate`, `begin`, `commit` and `end` are answered once
what they rest on is there, for a shard gives up its change on the answer.

### `setup` in two steps

A keeper set up over a map whose keeper was deleted would count shards and changes from 1. A map
has lived if its version is not 1 or it has more than one entry. If neither, only shard 0 knows:
every change can have been cancelled.

1. `setup` to a keeper that is not set up, over a map that looks new, **stores nothing** and
   answers `409`, "ask the first shard whether the map has lived, then set up again with its answer".
2. The caller asks shard 0 (`lived`), from outside, and calls `setup` again with the word: `0`, or
   `1` if it has seen a change, was ever put back, or holds something else than the whole space. A
   `404` counts as `1`. Any other word is no answer.

The keeper does not ask by itself: in its first event shard 0 asks the keeper, and the two would
wait for each other. A `setup` that is repeated asks nobody. An older caller gets the sentence of
step 1, with nothing stored. With `1` the keeper stores "not confirmed" *first*, and then that it is set
up: a keeper that dies between the two must not come back trusted.

### Whom a member believes

A fact about another actor outlives that actor's restore, so it is compared by something that a
restore does not bring back: by incarnation (the source of a grant, the directory, each shard that
`repair` or `clear_aside` has read), by a number that never comes again (a change, a request), by
the copy's own random name (before a source deletes), or it is not kept and is asked for in the event (whom
the map names). [The notes](0058-notes.md#what-each-one-knows-of-another) list every such fact.
**A new one needs its line there.**

## 5. `repair`

It reads every shard and the keeper, and refuses before its first step if one is silent, if the
highest shard number is too low, or if a range is `lost` or `stale`. Then, in this order:

1. **It lists the rows that the map leaves behind, and stops.**
2. Every shard that serves what this map gives another sets that aside. It was not put back: it
   serves under a later map.
3. `raise` confirms the keeper, and names the incarnations of keeper and directory that were read.
4. The restored shards come back by themselves, and the rest of the plan is that of ADR 0049.
   Before a change is taken on to its commit, every other server of its range is set aside.

Each step names the incarnation of the shard as it was read, and is refused for another one.

**The list.** For each range, the shard that the map names is compared, key by key, with every
other shard that has rows there. A key is on the list if the named shard lacks it, has it under a
lower version, or has the same version with another value. `repair` goes on only when it is called
again with that list (`repair_accepting`), and asks again at each later plan and at its end. An accepted line
speaks for its two shards, in the incarnations that were read, and for its range, not for the single keys: under the hold
no client writes, so while neither shard is put back the rows are those that were listed.
What was accepted is kept at the keeper and not shown twice. Two things it cannot tell: a key
that a client deleted looks like one that is missing, and a later write can have the lower version, since
each shard counts its own.

### An older map over shards that serve

If only the directory was put back, nothing is wrong with the shards, and yet a `repair` that keeps
this map takes their ranges out of service. So `check`, and `repair` with its list, first give the
way without a loss, to be copied:

```text
wasmkeep actor restore directory/shard:users --app TENANT/APP --bucket BUCKET --at 2026-12-24T12:01:59.596Z
```

- **It is known by this**: a shard serves on a map's word only, so one that is in no change and
  serves what this map gives another had it from a later map. Nothing is offered if the keeper
  does not list the change that gave it.
- **The moment** is 31 s after the keeper's last change ended. `actor restore` refuses one nearer than
  30 s to a change.
- **It lasts** for `--history-retention-secs` after the restore, an hour by default, whatever the
  directory has written since. The SDK cannot see the history, so the advice says this too. After
  that time the command refuses and changes nothing, and what is left is the list and the exports.
- While a change runs there is no such moment. The advice then says to which shard the source gave
  the range, and to put the directory forward to a point where the map names that one.

### What `check` promises when it says clean

> **Every range is served by the shard that the map names, and by no other, or moves in a change
> that a line names. Wherever another shard has a newer row, a line names that shard and the
> range. And nothing is half done that no line names.**

It says nothing of rows that only a history or an export has. "Newer" is by version, and leaves
out what a client deleted. New lines: `unconfirmed` and `noted OP` (the map notes a change that no
shard is in) block, and `repair` ends both; `waits S RANGE` (a restored shard waits for the map's
word) does not block. **An implementation keeps this promise as an assertion in its tests**,
wherever a report reads clean: it is what an operator lifts the hold on.

## 6. What stays, and what is frozen

Rows are deleted first-hand only: a source deletes on its target's `200` to its own `open`, which
names the very copy, by change, range, round and last page. These rules stay, and each guards a
deletion:

- a target that answers with fewer pages than it had confirmed gets the copy again from the start;
- a target refuses an older incarnation of its source;
- a `reset` names the copy that it empties. The token guards against a late call only while the
  target was *not* put back, since it comes back with the copy. After a restore it is the leaving that
  guards: the target is in no change;
- a page names the page before it, and `open` names the copy;
- "ended" proves nothing to a source that cleans.

A rule that works out from another actor's answers that somebody was put back does not come back.

### Frozen names

| Name | Who relies on it |
|---|---|
| tables `wasmkeep_shard_keeper`, `wasmkeep_shard_meta` and `wasmkeep_shard_ranges`: a keeper, or a shard, has a row there | the host, for the alarm and for idle limits ([ADR 0043](0043-rolling-upgrades.md)) |
| the column `own` of `wasmkeep_shard_life`, and the table `wasmkeep_directory_note` | `wasmkeep actor restore`, which asks where a member is not known to follow these rules |
| `WASMKEEP_HOST_INCARNATION`, its prefix, and the form `<scope>.<n>` | every SDK, and any app |
| the messages, as the shared vectors have them. A reader ignores what follows the fields that it knows | every SDK, and members of two versions beside each other |
| a caller before 0.16 refuses any byte after the fields that it knows: what a keeper of 0.19 adds to `status` goes only to a caller whose body asks for it | the same |
| `404` is "I do not know that question"; "no such change" is a `409`; `503` is asked again | the same |

## 7. Moving an existing map over

- **Nodes first, then the SDK.** On a node before 0.19 every shard and keeper built with the 0.19
  SDK answers `503`, says so in a sentence, and stores nothing: deploying the version before undoes it.
- **Let a running change end first**, stop the policy, and start none until the deploy is over. No hold is
  needed: a deploy reaches one actor after another, and members of both versions run beside each other.
  But a target with the new code gets no word from an old keeper, so a change that is committed then
  leaves its range *with no server* until the keeper has the new code. No row is lost.
- **Deploy the directory's class with the shards', from the Rust SDK of 0.19 too.** Under a new keeper with a
  directory built with an older SDK, or written in TypeScript, no split or merge ever begins. Every range is served.
- **A keeper or a directory that was ever restored** is not confirmed after the deploy, since
  nobody can say what came of it. One `repair` confirms it; until then no change runs, and a
  shard that was restored too waits, closed.
- **Until every actor of the map runs the new SDK, a restore is not covered**, and the procedure
  of ADR 0049 is the one to follow.
- **An app built with the 0.17 SDK** may go straight to 0.19. What it left is read right, or refused
  with what to do.
- **A whole app restored from a backup** renews every scope: every member leaves, and the map serves
  nothing until it is repaired. The hold and the `repair` are required.

**Only the Rust classes follow these rules.** A shard, keeper or directory class written in TypeScript behaves after a
restore as in 0.18, and the procedure of ADR 0049 is what protects its map. `Admin` in TypeScript follows them from the
operator's side: `setup` in two steps, `check`, `repair` with its list, and the advice. The other SDKs have `check` and
`repair` at most: they read `unconfirmed` and the note, and write the body of `raise`.

## 8. The price

Per change, one more durable write and two more questions; per restored range, one question. One small row per member. About
31 s per restore. A client's request costs no question, but at a shard that waits for the map's word: that one asks at most once a second,
whatever the clients ask.

**The closed window of a split is no longer bounded by the source alone.** A source whose time to be fenced ran out used to
serve again by itself. Now it asks first, so it needs the keeper, the directory and the bucket. If one of them does not
answer, the range stays closed until it does.

A restore that nobody attends to costs availability, never rows:

| Put back, with no hold, during a split or a merge | Served again with no operator, of 1,200 |
|---|---|
| the source, once | 1,115 |
| the target, once | 979 |
| both, up to twice each | 789 |
| the keeper or the directory, once | 972 |
| the source, and the keeper or the directory | 638 |

They are a part of more than 250,000 searched histories and combinations ([the notes](0058-notes.md#what-was-run)). In none was a row
lost without a line that says so, nor a range served by two shards. Each rule that a search guards was also taken out
once, and that search then failed.

## 9. What the model cannot see, and what stays open

**This is searched, not proven.** The Rust shard model runs the real handlers over simulated storage,
calls and time, with at most three shards that change places. It stands in for the host, and
three faults were found only by building it. These need tests on real nodes, and have a reason to be looked at first:

- which event is a restored actor's first, and what the host tells it: its own incarnation, and its caller's;
- that a restore leaves the alarm, and that it runs once the node that restored is gone;
- **two chains of calls that wait for each other**, since the model runs one event at a time. A new
  call between members has to be checked by hand against [the pairs that can cross](0058-notes.md#calls-that-can-cross);
- an upload that falls between two commits which belong together;
- a hold that a deploy has not set everywhere yet; a directory that dies; time that passes inside an event.

**Not promised:**

- *The keeper, the directory and shard 0 deleted* while other shards exist: nobody can say that the map
  has lived, and two shards can serve. `wasmkeep actor delete` refuses to delete a part of a map.
- Two operators who repair at once are not kept apart. Each step is checked by its shard.
- Rows are kept, not merged. A key deleted last on a shard that the map does not name comes back with the map.
- A shard restored to an old moment serves old rows if the map names it. That is what a restore is for.
- One batch of a source's cleaning can fall between its target's `200` and a restore of that target. Those
  rows are in the target's history.
- A row's version can come again after a restore, on another value. A client that writes only over the
  version it has read can be misled, as with any restored actor.

**Beside the released 0.18.1** the final code was run once, before 0.19: 20,000 random deploys, `setup` in every mix of
old and new, and a whole change in each of the 16 mixes. No write was lost and no range had two servers
([the notes](0058-notes.md#beside-the-released-0181)). A later change of the protocol has to be run so again.
