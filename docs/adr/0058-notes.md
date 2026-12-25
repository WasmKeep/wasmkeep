# 0058, the notes: how it was found, and the details

**[ADR 0058](0058-a-restore-brings-back-rows-not-rights.md) is what holds.** This file is what stands behind it: the reasons in
full, the messages byte by byte, the rules that were withdrawn, the runs. It was written while the design was searched for, and is not kept up
with the code. The shared vectors are the authority on the messages. The sections have the numbers of the record.

## How it was found

The first answer was a set of rules about what *other* actors say: a target that has fewer pages than the source remembers was
put back; a source that calls under another incarnation was. Each rule closed one schedule, a longer search found the next, and
each needed a case for "but that one was put back too". A shard that serves what the map gives another was found
in 671 of 5,295 combinations of moments under them. What ended it was to stop guessing: the host says who an actor is, the
actor compares, and only the map gives rights back.

### What was withdrawn, and why

| Built or decided | Why it went |
|---|---|
| Working out from another actor's answers who was put back | above |
| A target keeps a copy when another incarnation of its source calls, and remembers that it was put back itself (`kept`) | a restored member is in no change: nothing sets it any more. Never released |
| The keeper works out from its own record which change runs, and `repair` tells it of one that it forgot | it can die between the directory's commit and its own record, with no restore at all: old rows in 24 of 48 cases. The note in the map replaced it |
| The callee's incarnation in every call | nothing is left for a late call to act on: 19,494 calls delivered again |
| "A source past its seal never serves again", as a reason | false: it serves again when its commit is refused. The rule now asks the map |
| The directory known by the version of its map | a map put back, repaired, and put back to a later moment goes forward: two shards served one range |
| A target, or the keeper, *wakes* the restored source by a call | two chains of calls wait for each other. The model could not see it. The restore leaves an alarm instead |
| The keeper asks shard 0 whether the map has lived | the same: shard 0 asks the keeper in its first event. With a limit of its own of 2 s first, which the host cannot give: one deadline is for all calls of an event. The caller of `setup` asks |
| A digest of each row in `repair`'s list | two values can be made to share a weak one, and no SDK carries a strong one. The data is sent |
| Only the newest version compared, where the named shard has the whole range | a shard put back *earlier* that has taken writes since lacks rows under its newest version |
| A change's number raised past the known ones only | a number that everybody who knew it was put back from came again. Past the clock too |
| The advice for a range that is lost names the map's shard | if the map is older than the change, that shard took no part in it. The source says whom it gave the range to |

### Found by building it, not by the model

A listing, and the keeper's own alarm, did not compare: in the model the first event was always another. The keeper was never told who called it. And
a repair that keeps an older map takes healthy shards out of service, which the reports called right: seen only when an operator's
way was followed to its end.

## 1. The host: a contract of its own

Useful to any actor that must not act on a restored past, not to shards only. Built in
0.19, before anything else here. Two parts: an actor can read who it
is, and a restored actor does not run before everything sent in its past is over.

Names of constants and functions are those of the code at the time of writing.

### 1.1 An actor can read its own incarnation in every event

- **`env.get("WASMKEEP_HOST_INCARNATION")`** answers it. No WIT change, no new host call: the
  interface returns an optional string already.
- **In every event**: a client's request, a call from another actor or from the front, an
  alarm, a socket event, `on-init`. The header `x-wasmkeep-incarnation` on a call from
  another actor, all there was in 0.18, stays, and says the same.
- **One value for the whole event**, and the one under which its writes commit. After an
  `actor restore` the first event that runs guest code reads the new one. One exception,
  as for the header: after `delete-self-durable`, `none` for the rest of that event.
  While the component is instantiated, before any event, it is `none` too.
- **The host's word only.** The *prefix* `WASMKEEP_HOST_` is reserved, not one name, so that
  the next value needs no new rule. `deploy --config`, `--requires`, `--env`,
  `--front-env`, `dev` and `secrets set` refuse a name that starts with it. If a running app has one already, the host's answer wins, and a
  name of that prefix that the host does not know is `none`. The whole of `WASMKEEP_` cannot
  be reserved: `WASMKEEP_SHARD_HOLD` is set by users.
- **Not known is `none`**: never an empty string, never a made-up value.
- **The front** is no actor: `none`.

The host reads the value from the actor's metadata once per hold, before any guest code
of that hold (`learn_incarnation`), and keeps it with the event (`CallContext.incarnation`).
`env.get` answers from a map shared by the class, so this name is answered per event,
before that map is asked. **Every SDK that reads the environment reads it**, with no change:
the name is passed on to the host as it is.

#### What the guest gets

| Case | Value | What a reader may conclude |
|---|---|---|
| A node of 0.17 | `none` | Nothing. **It can be a restored actor.** |
| A node of 0.18 | `none`; the header on calls between actors | The same, but for those calls |
| Before the first `on-init` is recorded | `none` | Nothing. The actor may be new, or on an older node |
| Never restored in this life | `<scope>.0` | |
| After `n` restores by nodes that count | `<scope>.<n>` | |
| Restored by a node of 0.17, then run by one that has this record | a new scope, and **`.1`** | Restored. A new life that begins because of a restore starts its count at 1 (`begin_life_after_uncounted`), as the first counted restore of an actor with no life does |
| The same, first run by a node of 0.18 | a new scope, and `.0` | **Reads as never restored.** It differs from any value stored before |
| A life begun before 0.18 and never restored | `<scope of life 0>.0` | |

A reader **cannot tell `none` on an old node from `none` on a new actor**. One that has read
a value before, and now reads `none`, runs on an older node, and may have been restored
since. What it does then is its own rule; it must not be "go on".

#### What changes the scope

The scope is made of the app's epoch and the actor's life. The epoch is a hash of two
markers in the app's prefix, `recreated` and `restored` (`blobs::epoch`).

| What happens | The value |
|---|---|
| Failover, move, eviction, restart, upgrade, redeploy | the same |
| `actor restore` | `n + 1` |
| Any delete of the actor, then a new life | a new life, so a new scope, `.0` |
| `deploy --recreate` | new epoch: a new scope for every actor |
| A whole-app `backup restore`, in place or into another bucket or app name | writes `restored`: the same. **So a copy of an app made with the backup tools is told apart from the original** |
| `dev`, or a node with no bucket | the epoch of no markers, and the life in the data directory: `<scope>.0`, the same across restarts as long as the directory is kept. `actor restore` needs a bucket |

#### A rewind that is not the host's

**Not seen**, because the metadata is rewound with the rest: objects of a bucket put back by
hand or by the bucket's own versioning or snapshots, a bucket copied object by object, a data
directory copied or put back. The actor reads a value that it had before, and two copies of
one app read the same ones. Only `actor restore` and `backup restore` count as a restore. The
guide says so, and says to use them.

### 1.2 A restored actor runs once nothing sent in its past can still start

Knowing its own past protects an actor from itself. It does not protect the *others* from a
call that it sent just before: a "delete that copy" still on its way when its sender is put
back to a time when it had not sent it. The receiver sees an ordinary call.

So two rules, one at each end. Together they give a number.

**(a) A node does not *start* an event for a call that is too old.** A call between nodes
carries the time at which it was sent, in its signature (`StartBy`).

- **The limit** is `FORWARD_TIMEOUT` (30 s) after that time, when the sender gave up: nobody
  waits for that answer any more. It is never more than 30 s after the call *arrived*, so a
  sender whose clock is ahead gains nothing. The node keeps it on its steady clock and
  compares its wall clock too, which counts a machine's sleep. A machine frozen by its
  hypervisor and gone on with neither clock moved forward is not covered, by this rule or by
  the wait, as it is not for a lease.
- **Asked three times**: when the call leaves the actor's queue; once the actor is held,
  since a takeover's restore can be long; and just before the guest runs, since an
  activation can be.
- **What the caller is told**: `503`, `Retry-After: 1`, as for any call that a node could not
  run. The call's handler did not run, so it may be sent again. The actor's `on-init` may
  have, on the third question, and is kept. A placed call's sender runs the call itself.
  Whether the sender has left is asked again at the same three places.

This is needed. The host also leaves out a queued event when it *sees* that the sender has
left (`ActorState::abandoned`), and it does not always see it: not when the sender's machine
vanished, or the network was cut, without closing the connection. A call's body is read whole
before the call is queued, up to 30 s after its head arrived, and the wait in the queue comes
after that. The check of the signature is made before both, and allows 60 s. The rule does
not depend on seeing anything.

**It is for calls that a node signed**, and that is enough: what an actor sends another
actor on another node is always one, on the public port and the cluster port alike, and one
sent a second time is signed again. **A client's request that a node forwards is not one.** It
goes to the queue while its body still arrives, and carries a signed time only when the
cluster's secret is loaded and the client's address is known. No actor sent it, so it breaks
nothing here: but **a client's request sent before a restore can still arrive after it**, and
run on the restored rows. So can what an actor sent out of the platform (HTTP, a queue, a
database) and that comes back in.

**The caller must still be this node's when it calls.** A process that is stopped while its
lease runs out (a paused machine) goes on for a moment with the event that it should have cut.
By then another node may have restored the actor. So the node checks its hold on the caller
**after** it has signed the call, and does not send it if the hold is gone. The signature's
time is then one at which the hold was still valid, however long the process stopped before,
between or after. A call that is sent long after the check has its age, by (a), and the
restored actor waits for it, by (b).
On the caller's own node, where nothing is signed, the callee's side asks the same just before
its event starts. Of what else such a process may still do, nothing reaches another actor: an
alarm that it hands over is the actor's own, and the peer reads the database before it fires
it; a request that it forwards is a client's; a segment that it uploads is of an older
generation and no restore reads it; a file that it writes is in the actor's own namespace.
What it sends out of the platform is not covered.

**(b) The first event of a restored actor waits.** The bound is

> **W = `FORWARD_TIMEOUT` + the largest clock difference that leases tolerate: 31 s with the
> defaults.**

- *Between nodes*: by (a), a call starts at most 30 s after it was sent by the callee's clock,
  which is W at most.
- *Inside one node*: no wait is needed. The restore runs in the actor's own queue, so its last
  event has ended, and a call ends with the event that made it: its place in the callee's
  queue is then empty, which that node knows at once. (While it runs, such a call can wait as
  long as the event's wall less its margin, 25 s with the defaults. That is over before the
  restore begins.)
- *A call that has started* before the wait is over may end after it. It is one event of the
  callee, so whatever the restored actor says to that callee comes after it.

**The wait belongs to the actor's data, not to who restored it.**

1. The segment that replaces the database also writes a mark, `restore_wait`: `wait` and the
   restore's own marker. A mark that names another restore came with the staged snapshot,
   and says nothing.
2. Any node that loads an actor with that mark waits W before anything of the guest runs, its
   instantiation included. Then it writes `over` in the mark's place. So does a node that finds
   a restore which nothing counted (`uncounted_restore`): a node of 0.17 did it.
3. **The clock is the waiting node's own steady one**, from when it first loaded the actor
   after that restore; the node that restored it counts from the replacement. If the actor's
   holder changes meanwhile, the next one waits W from the start. The time is kept for the
   node, not with the actor: one that hibernates while it waits does not begin again, or an
   actor asked for once a minute would never answer. It counts the time that another node held
   the actor too, and may: what must pass is time since the restore, whoever holds the actor.
   A call from before it was sent before the node first loaded the restored actor. In between no
   node runs the actor before its own wait is over, and what the actor sends then is not of the
   past. Another restore of the actor is another wait, and a delete drops it; so does the next load
   that finds nothing to wait for, after a delete on another node.
4. If `over` is lost with its node, the next one waits once more. Nothing needs to be in the
   bucket before the first event.
5. **The wait ends by itself.** The node that waits leaves itself a job for its end, which
   arms the actor's alarm and uploads the mark. So the first request to an actor restored an
   hour ago does not wait. Without the job, or with its node lost, it does, once.
6. **A restore by a node of 0.18** (an older command and an older holder, during an upgrade) is
   counted and leaves no mark, so a node of 0.19 does not wait for it. The 0.18 node runs the
   restored actor itself, at once, and a callee on 0.18 has no rule (a): a wait later would
   protect only an actor that ran nothing and moved within 31 s. The upgrade page asks for no
   single restore until every node runs 0.19.
7. **A node that goes back to 0.18** after a restore by 0.19 does not know the mark. It keeps it
   with the rest, runs the actor at once, waiting or not, and its own restores leave another
   marker, which the mark then does not name. If the actor had not waited, the next node of
   0.19 has it wait, once, for nothing.

**An actor deleted while it waits** begins its next life at once, as after any delete: `replaced`
names the delete.

**During the wait the actor answers nothing:** requests, calls and WebSocket upgrades get `503`
with the seconds left in `Retry-After`. They are refused at their turn in the actor's queue,
which is short since nothing runs, so that none waits there for the actor to run again. Its
sockets were closed before the rows were replaced (1012, `actor restored`). Its alarms wait, and count no failure. `wasmkeep actor
restore` says it: done, and answering again in about 31 s. The metrics are
`wasmkeep_restored_actors_waiting` and
`wasmkeep_admission_unavailable_total{cause="restored"}`; the log has one line at the start and
one at the end.

**A restore starts only once every node of the app announces that it does (a)**, stopped nodes
included, by the word `restore-wait`, as the gate of 0.18 does for `incarnations`. A node
without it would start an old call. And the request is `wasmkeep-restore 3`, with the same
fields: a node of 0.18 that holds the actor refuses it and replaces nothing. A node of 0.19
carries out versions 1 and 2 too, with the wait.

**An actor never restored pays nothing**: no request to the bucket, no write, and no read of its
database that was not made before. An event pays for a comparison of two times (a call from
another node), a look at the hold (a call by an actor) and one name in `env.get`.

**Proven needed in the shard model:** without the wait, late calls took rows again, 2 in 560
histories. The model waits before the replacement and this waits after it. The two are the
same to every other actor: in both, the restored actor says nothing until its old calls are
over.

### 1.3 The callee's incarnation in a call: not part of the contract

A caller could name the incarnation that it means to reach, and the host refuse the call if
the callee has been restored since. We expected to need it, and **take it out**: every call
ever sent to an actor, 19,494 cases, was delivered to it once more just after its restore,
with no row lost, never two servers and nothing served incomplete. A member that left
everything has nothing that such a call can act on. The wait keeps most of them away too.

### 1.4 What the tests show

In `crates/wasmkeep-server/tests/cluster/restore_wait.rs`, `incarnations.rs` beside it, and
the unit tests of `StartBy`, `restore_wait` and `Cluster::call`:

- The value in each kind of event, equal to the header's where both exist. With WASI 0.3 only
  the header is tested; both come from one place.
- Across an eviction, a move, a failover, a redeploy: unchanged. After a restore, a delete, a
  restore of the whole app: changed.
- A failover right after the replacement, and one during the wait: the restored actor never
  runs under the old value, and never before W on the new holder.
- A failed restore: no wait, and the same value.
- What a restore by a node of 0.17 leaves: the wait, and a new scope, `.1`. What one of 0.18
  leaves: no wait. The databases are made by hand; no older binary runs in them.
- A call that waits in a busy actor's queue past its time with its connection held open, and
  one whose body arrives slowly: neither is run.
- A request, a call, a socket and an alarm during the wait.
- A name with the reserved prefix: refused, and `none` when read.

Run by hand, with two nodes and an S3 server on one machine, one node stopped past its lease
and its actor restored on the other. Not kept as tests: a round takes two minutes, and the
first needs a debugger.

| | Before this record | With it |
|---|---|---|
| The caller's node stopped just before it signed a call, and gone on once the actor was restored; plain HTTP between nodes | the call ran, after the restore: 3 of 3 | not sent: 3 of 3 |
| The same over mutual TLS | not sent: the callee's heartbeat, as last read, had expired | not sent, by the check of the hold |
| The sender's node stopped while its call waited in a busy actor's queue, and the calling actor restored | it ran, 49 s after it was sent, over plain HTTP and over mutual TLS | not run |

The first needs the process to stop at that very place, the restore to be done within the 20 s
that a connection to the other node is kept, and the call to be written before the lease's end
is noticed. The debugger chose the place, and let that thread run first. A process stopped at
random places did not show it.

## 2. Who may serve

### The note in the map

A name is not enough. A split 0 to 1 is over, shard 1 takes writes, and a merge 1 to 0 has just
been committed. Shard 0 is put back to before the split. The map names it for everything, and
its rows are whole, of the time before the split. Shard 1 still holds the newer ones, behind its
fence.

So **the directory notes with each change that it runs**: its number, the range that it gave, its
source and its target, in the transaction of the change. The keeper has the note taken out when
the change ends. The map's version does not move for that, so clients read nothing again.

The keeper could not know this from its own record. It can die between the directory's commit and
its own writing of it, and be put back to before both: with a planted stop, one restore of a
target served old rows in 24 of 48 cases. With the note, in none.

### What the directory answers

Three new questions, from the map's owner alone. The answers to `entries`, `lookup`, `split`
and `merge` do not change: their readers refuse anything after what they know.

| Question | Answer |
|---|---|
| `named` (no body) | the map, and the note: **ended**; **open** (`op`, `lo`, `hi`, source, target); or **unknown** (`op`): code from before the note made the last change |
| `note op [open]` | writes the note of the last change, if it is `op`: it runs (all five fields), or it has ended |
| `settle op` | takes the note of `op` out; another one's stays |

It keeps the number of the last change made *with* a note. If that is not its last change, the
answer is unknown. All three may be repeated. **An older directory answers "not found"**, and so
do the defaults of the SDK's `Dir` trait: a build that forgets one of them stands still, and does
not pass for "no change".

### What the keeper answers

`named lo hi` gives the map's version, its entries over the range, and one of three words:

| Word | When | The shard |
|---|---|---|
| 1, ended | no change runs | the rule, by name |
| 2, open `op lo hi` | that change runs | does not serve `[lo, hi)`, unless it is that change's target and opens its copy now. Given to it: its own rows there go aside, older than the source's. Given to another: closed, asked again |
| 3, not known | unknown at the directory, and the keeper does not know that `op` either | as if one ran: closed, asked again. **An answer without a word is this one** |

A source that has given up, and asks where its range went, is answered by name alone.

The keeper adds to the note what it knows: **unknown** `op` is its grant in progress (it has it
noted, with both names, which are in the grant) or one that it saw end (noted as ended). **Open**
for one that it saw end is taken out. At a directory that does not know the question, it goes by
its grant and the map. That is sound: no change begins there, and no keeper is confirmed there
([sections 4](#4-a-keeper-or-a-directory-that-was-put-back) and [5](#5-repair)).

### The bytes

Numbers are `u64`, texts are length and bytes, as in the calls of ADR 0049. In the calls of this table an end
`hi` of `0` is the last point; `repair` and `aside` keep the form that they have, a flag and a value. `OPEN` is `op lo hi source target`.

| Call | Body | Answer, `200` |
|---|---|---|
| shard to keeper, `named` | `lo hi` | `version n`, `n` times `lo hi target`, then `1`, or `2 op lo hi`, or `3` |
| target to keeper, `fate` | `op` | `0` to `3` ([section 3](#the-other-member-of-its-change)); `409` for a change that this keeper never gave: the target changes nothing and asks again, and the next `repair` counts past it |
| `status` of the keeper | as before | as before, then unconfirmed `0` or `1`, then the note: `1`, `2 OPEN`, `3 op`, or `4`: an older directory; then the directory's incarnation, empty if it says none, the keeper's own, and what was accepted, as in `accept` |
| `raise` | `op shard`, then nothing, or `map 0`, or `map 1 OPEN`, then the incarnations of the directory and of the keeper that `status` gave ([section 5](#5-repair)) | `raised` |
| `accept` of the keeper, under the hold | `n`, then `n` times `shard of lo hi named named-of` | `accepted` |
| `setup` of the keeper | as before; the second time, then shard 0's word: `0` or `1` | as before; or `409`, "ask the first shard", when it needs that word ([section 4](#4-a-keeper-or-a-directory-that-was-put-back)) |
| who sets a map up to shard 0, `lived` | nothing | `0` or `1` |
| `inspect` of a shard | as before | as before, then the shard's incarnation |
| `repair` of a shard | as before, then the incarnation that was read | as before; for another incarnation `409`, "this shard was put back since it was read" |
| `aside` of a shard, to delete | `lo`, `hi`, `1`, the count of rows, as before; then the incarnation that was read; then `n` and `n` times `shard incarnation`, of each that serves some of the range | the same `409`; or `409`, "shard N serves the range, and was put back since it was read" |

`404` says that the other side does not know the question. "No such change" is a `409`, never a `404`.
`503` is asked again. What an older actor sends or reads ends before the new fields, and a missing word
of the note is `3` in `named`, `4` in `status`. The directory's three questions ran in the model as
function calls. Their bytes: a change's
number is a **text** here, as in `split` and `merge`, since a directory serves other owners than a keeper. `named` has no body
and answers the map as `entries` does, then `1`, or `2`, the number, `lo hi source target`, or `3` and the number; then the
directory's incarnation, empty if its host says none. `note` is the number, then nothing, or `lo hi source target`. `settle` is
the number. Both answer `200` with no body, also for a change that is not the last one, where they change nothing.

- **`named` answers only what the bucket holds**: it flushes first, and a flush that fails is no answer. The note is written in the
  transaction of the change itself, in a table of its own; the map's tables keep their form, so the version before opens them
  after a rollback, and a change that it makes then reads as `3`.
- A number that is not one, from another owner, is `3` to the keeper: not known, never ended.
- `404` is "no map" as well as "older code". The keeper asks `entries` to tell them apart: that answers `404` for "no map" alone.
  Both are "not confirmed", and `raise` says which.

### Every start

| A range starts to be served when | On whose word | If the keeper does not say |
|---|---|---|
| a target opens a copy: a split, a merge, a repair's move | the map; and the copy is the one its source names, sealed | not opened; its source asks again |
| a source reopens a fenced range: its budget ran out | the map | stays closed, asked again |
| a source gives up, is cancelled, or its commit failed | the map. All of it: served. A part: that part, the rest aside, in one transaction. None: aside, once the target has dropped its copy | stays closed |
| a range that serves again is released, once the bucket has that fact | the map, **again**: a restore can lie between | stays closed |
| a restored shard comes back ([section 3](#3-a-shard-that-was-put-back)) | the map, for each range whose rows are whole | stays closed |
| `repair` opens a sealed copy, or forgets a change whose range is closed | the map, asked by the shard, not the repair's report | the step fails; run `repair` again |
| `clear_aside` reopens a range that the map gives this shard | the map | refused |
| `clear_aside` reopens one that the map does **not** give it, for lack of a complete copy elsewhere | **the operator's**, the one exception. The map is held, and the shard asks every other shard whether it serves any of it | refused |
| shard 0 is born | the keeper's: no map yet, or the one that `setup` made, never changed. If the map has lived, an empty shard 0 is given nothing, or it would serve a range without its rows: `check` says `none` | born closed, asked again |

A shard that dies and comes back from its bucket serves what the bucket says, if its incarnation
is the same. That is not a start.

## 3. A shard that was put back

One value per shard: the incarnation that it last ran as. In every event, before it answers or
does anything, it compares it with the host's.

- **The same**: one comparison, no call, no write. (The table for it is made in `on-init`.)
- **"Every event" is every way in**: a key, a listing, the alarm, a call of the map's own, and for the keeper its alarm too, where it
  must also be confirmed before its policy reads anything. The comparison sits **inside** the functions that say whether a shard may
  serve (`admit`, `serving`, `served_version`), which apps with a store of their own call, and not in front of them.
- **It has stored nothing**, and the host's ends in `.0`: it stores it and goes on. Ends in
  anything else: it was restored at some time, perhaps before this code came. It asks the keeper
  first. Answered `404`, the keeper has the old code still: it stores nothing and goes on. Any
  other answer: it leaves, and is given back in the same event what the map names it for.
- **The host gives none**: `503` to every call, `inspect` and `status` too, and nothing is done or stored ([section 7](#7-moving-an-existing-map-over)).
  Not in `on-init`, where a host does not say it yet: there a shard only makes its tables.
- **Another**: it was put back. In one transaction, with no call to anyone, it leaves:

| What it has | becomes | because |
|---|---|---|
| a range it serves | `closed` | its rows are whole, as of the restore's moment |
| a range fenced as a source, not cleaning yet | `closed` | whole as of its fence |
| a range it had begun to clean | `aside` | some of its rows are gone |
| a copy it was receiving | `aside`, and the highest change it has *seen* goes back to that change's number less 1, or to the highest that it has *ended* if that is more | some of its rows never came. Once they are cleared, that change may send them again from the first page |
| the row of its change, and the keys written during it | deleted, but for a target that had **opened** | it is in no change. An opened copy is open in these very rows, and its source waits for that answer |
| the stored incarnation | the host's | |

`aside` keeps the rows and serves none; an operator exports, compares and clears them. Then the
shard asks the map for each `closed` range that no change explains: served, or aside, part by part. A
change explains the range that its row covers (`lo`, `hi`): that is how the fenced range of a source
that was not restored is told from one that was, after a restart too.

A call that fails on the way (the keeper is moving) is a `503` too, and asked again.

### The other member of its change

A restored member leaves without a call. **Its partner asks the keeper.**

- The keeper stores with each grant its source's incarnation, in the same transaction. A call from
  that source under another one says that it was put back. A restored shard makes one in its first event ([who wakes it](#a-restored-shard-that-nobody-calls)).
- A target asks **once a minute**, by its alarm, as long as it is a target, what became of their
  change (`fate op`):
  0 it has ended, 1 it runs, 2 committed (the note says so), 3 committed and its source put back.

| Put back | Its partner | How it ends |
|---|---|---|
| the source, before the commit | a target that receives | The keeper ends the grant, the source serves again, the target sets its copy aside: another life of the source can have sent rows that nobody else has |
| the source, after the commit | a target with a sealed copy | A commit comes only after the seal, so that is the copy committed. The target asks the map, opens it, and ends the grant |
| the source, after the commit | a target that has opened | The target ends the grant. The source's rows stay aside |
| the target, before the source cleans | a source that copies, or holds the range fenced | The target has nothing of the change and says so: the copy starts again from its first page. Its own half copy is aside and is in the way until the operator clears it: `check` says `blocked` |
| the target, to a moment when it had opened | a source that waits or cleans | Its row stays, its range is `closed`. It is the target of the change that the note names, so it opens that copy again on the map's word and **serves**. It answers `200`, the source cleans, and the change ends |
| the target twice: to before it had the copy, then to after it had opened | a source that copies again, fenced | The target answers `open:` to a `reset`. The source asks the map, and if that gives the whole range to another shard it sets its rows aside and ends the change ([below](#a-source-whose-target-has-opened)) |
| the target, after the source began to clean, to before it opened | a source that cleans | **The operator's.** The restore asked for a moment before those rows came, and the source has deleted some on the target's word. They are in the target's history. `check` says `lost`, `repair` refuses |
| either, to before it had a range that the map gives it | | The operator's: `check` says `none` |

### A restored shard that nobody calls

**A restored actor does not run by itself unless the moment that it was put back to had an alarm.** Seen on real nodes: with one it
ran once its wait was over, also when its node went before that; with none it never ran. A shard in a change had an
alarm. One put back to a quiet moment has none: it never leaves its change, the keeper's grant stays open, its target waits, and no
other change of the map can begin. In the model, 208 of 619 such restores stayed so.

**So the restore leaves it an alarm.** A restore by 0.19 replaces the database in one segment, which carries the mark of the wait
([section 1](#1-the-host-a-contract-of-its-own)). If the actor is a shard or a keeper of a map, **that same segment sets its alarm to the
moment of the restore, unless the one that is there is earlier.** A later one does not count as one: a key that expires in ten days gives a
shard an alarm in ten days. After the wait the actor runs once, compares, leaves, and asks the keeper, which learns of it from
that; then it sets the alarm that it needs, for its change and for the keys that expire. A directory needs none: it does nothing by itself.

- **The host knows a shard and a keeper by what the restored database holds**, never by a class's name: a row in the SDK's table
  `wasmkeep_shard_keeper` is a keeper, one in `wasmkeep_shard_meta` a shard. An actor with neither is an ordinary one: its alarm is
  neither set nor moved. The host relies on these two names from here on, so they are frozen
  ([ADR 0043](0043-rolling-upgrades.md)).
- **It does not depend on the node that carried the restore out.** An alarm in a database wakes nobody if that node is gone. Its entry in the
  bucket's index of alarms ([ADR 0009](0009-alarms-in-a-cluster.md)) is written before the restore is reported
  done, by the rules of any alarm, so the sweep of any node finds it.
- **An alarm that comes early is harmless**, also to code that does not know this rule. The shard's handler does what is due, finds that
  nothing is, and sets the time of its own work again. Tested in the model with this code and with the released 0.18.1: a key that expires in
  ten days keeps its day, however often the alarm comes before, and a change ends with one alarm too many between every two of its
  own. The handler of 0.17 has the same lines.
- **Nothing can fall between**: the rows, the mark and the alarm are one segment. A command that dies after it has done all of it, and
  one that dies before has done nothing.
- **A backup restored whole** wakes nobody by this. Every member of its maps waits for the operator's `repair`
  there anyway, and that reads each shard, which is its first event.
- **An app with its own class around the shard's handlers** gets one alarm early, and its own time for the next one is gone: it sets the
  alarm again at each run, as the shard's handler does.
- A shard that could not ask the keeper, for whatever reason, sets its alarm for a second later, also before it has stored who it is.

**Not a call from the one who waits.** We built that first: the target, which asks the keeper once a minute what became of its change,
called its source as well, and the keeper called the source of a grant before it refused another change. It ended every
case in the model, which runs one event at a time. On nodes it is wrong. An actor handles one event at a time, and a source
that sends a page waits for its target's answer: if the target calls it in that minute, each waits in the other's queue. A node
refuses a call back to a caller (`reentrant`) within one chain of calls. These are two chains, so nothing refuses them, and both wait
until the call's limit of 30 s, the range fenced meanwhile, in every healthy change that lasts over a minute.

### Calls that can cross

The model cannot show two chains that wait for each other, so it wrote down each kind of call that it
ever made, and from that list these are the pairs in which each side can be in the other's queue. A shard calls the keeper in every state;
a source calls its target, never the other way round; a directory calls nobody.

| One waits for | while the other waits for it | When | |
|---|---|---|---|
| the keeper, a shard: its policy reads or starts it (`inspect`, `middle`, `start`) | that shard asks the keeper (`named`, `begin`) | a map with a policy. No grant is in progress then: the policy reads nothing under one. So a shard that comes back from a restore, or an operator's own split in that moment | as before |
| a shard with rows, the map's shard: `have`, for `repair`'s list | the map's shard sends the first one a page or `open` | a `repair` of a map that is not held: held, a source takes no step but a repair's move, and the list is not read during one | **new** |
| a shard, all others: `inspect`, to reopen or drop a range aside | one of them does the same | two operators at once | as before |

Each ends by the call's limit, at most 30 s, as if there were no answer, and is made again. Nothing is served, deleted or opened on a missing answer.

### Calls that land after their end

The pairs above are calls that wait. A call can also be given up by whoever sent it, and land later: this kind the walks did not judge
until a reviewer named the case. A late change of the map landed only at the end of a random history, and a range lost by it
counted as the operator's. Now it lands at any step, and may take nothing that a shard serves.

| Sent by the keeper or a member, and landing late | Why it does no harm |
|---|---|
| the keeper's change of the map | its grant ends only once the directory has shut it out (`fence`) |
| the keeper's note that a change runs, after that change has ended | the keeper takes it out at the next question: its number is not above the last that ended |
| `commit` of a source that was put back since | before the keeper has heard of the restore, the change is made, and the source hears that it runs. After, it is refused |
| `begin` of such a source | its next call ends the grant, which has changed nothing |
| `page`, `reset`, `drop`, `open` | each names its change and its copy, and an older incarnation is refused. A target asks the map in the same event before it opens |
| `raise`, a step of `repair`, `aside` | served under the hold only, for the incarnations that were read |

`fence`, from the keeper to the directory: the change's number (a text, as in `split`) and the version that it was asked at. The answer: `1` if
that change was made, else `0`, then the map's version now. If the version is still the one asked at, it moves by one; the entries stay. Repeated, it moves nothing more. An
older directory answers `404`: then the keeper ends nothing by itself, and `abandon`, a step of `repair` under the hold, goes on without, since
a call from before the hold is over.

### A change that nobody ends

**What it costs, and who sees it.** Its target asks the keeper once a minute: 1,440 calls a day, and as many
small writes for its alarm. It goes on as long as that lasts, for the next answer can be the one that ends it. `check` names the change, its
source and its step (`change S OP step`), or the grant that nobody drives (`grant OP S`); the policy stops on it and says so. No node is needed
for it to end: another one takes the actors of one that is gone.

### A source whose target has opened

A target that has opened takes no page and no `reset`: it answers `open:`. A source that is fenced
(`closed`, `sealed` or `committed`) and hears that **asks the map in the same event**:

- The map gives **none of the range to this shard**: to the target, to a third one, or to two that divide it. Or
  a change that has not ended gave away exactly this range, whichever change it is. Then the source sets its
  rows aside, tells the keeper that the change has ended, and drops its row.
- Anything else (this shard, a part of it, no answer): it stays closed and asks again. A map that gives it a part
  is one that was put back: `repair` ends that case.
- `cancelling` is the fourth such step while its range is still closed: a directory put back can refuse a commit
  that is made again, after the target had opened.

Without this it sent the same pages for ever, and no `repair` ended it.

**Why this is safe rests on what the source does, not on how it came there.** A tempting reason is that
a source past its seal never serves again, so that what the target opened must be its own copy. *That is
not true*: a sealed source serves again when the directory refuses its commit, and `repair` can take a
source past its seal that had not sealed that round. What holds instead:

1. It **deletes nothing**. Whatever round the target opened, and whichever of the two has newer rows, both
   have all of theirs, and `check` names the range aside, always, with newer rows in it or not.
2. It **stops serving nothing**. Fenced, it serves nothing of the range in any of the three steps.
3. It **starts to serve nothing**, and takes the range from nobody that the map names: the map was asked in
   that event, and names another.

| How the source came to be fenced beside an open target | |
|---|---|
| It sealed, committed, and its target was put back twice | the case above |
| It reopened, or its commit was refused, and it served since | it has written that: a new round, no seal. If it is fenced again its rows can be newer than the target's. They stay, aside. **Nothing says that they are newer** (below) |
| `repair` took it on to its commit without a seal of that round | the same: nothing is compared, nothing deleted |
| **It was itself put back**, to before or after its seal | it has no row of that change: it left in its first event ([section 3](#3-a-shard-that-was-put-back)), before it could hear an answer. Its ranges come back, or go aside, by the map |
| It was put back before this code came, and its keeper is older still: the one case in which a restored source goes on | its row is of another time, but points 1 to 3 do not need it: rows aside, nothing deleted |
| The directory was put back too, and names this source | the map does not give the range to another: it stays closed. The keeper is not confirmed, so `repair` speaks first |

**What aside costs.** *Versions do not say which write came last*: they are counted by each shard. A key written
last on the source can have a lower number than the target's older one, or the same. So the report is clean, with
a line `aside`, and the advice for every range aside says: versions do not say which write came last; export and
compare before the hold is lifted. And rows aside are in the way of a later change that brings the range back: an
automatic merge stops there until somebody clears them.

### A source whose target has ended the change

A target takes no page of a change that it has ended. Until 0.18.5 `repair` ended the copy at the target first,
then the change at the source. Cut off between the two, it left the source beside a target that takes nothing:

- One that still copied tried again until it gave up: after an hour by default, never with `give_up_after_ms`
  at 0. It served all along, but no other change of the map could begin. A longer run of the random histories
  found this (seed 7600377, now always run).
- One that was `sealed`, with a class in TypeScript or of an SDK before 0.19, **lost rows**. Once the hold was lifted it
  committed, took "ended" for opened, and deleted the only rows that a shard could serve. The target's copy was aside,
  and need not be whole. A second `repair` planned nothing for it.

**Now the source ends first, with `forget`; then the copy goes aside; the next round ends the grant that nobody is in.**
A `forget` asks the target nothing, so it cannot delete the copy. That was the reason for the other order. It serves
the range again, or sets it aside where the map gives this shard none of it. Every shard since 0.16 takes that step.
Cut off after any step, and the hold lifted at once, nothing commits, opens or deletes: the keeper's grant stands until
a `repair` runs again, and no other change begins. `check` is not clean in that state: it says `grant`, and
`incoming` with `orphan`, or `aside`. In the old order it was clean.

One case keeps the old order: a range that serves again after a reopening, and is held until the bucket has it. A
shard before 0.18.6 that forgets its change there does not release the range. In the key-value store its next alarm
does, but one with a store of its own sets no alarm for it. That source still copies, so nothing is committed if a
repair stops between the two.

Two rules stay, for what an older `repair` has left:

- A Rust source that copies, or is closed without a seal of that round, cancels its change when it hears that the target
  has ended it. It asks the map before a closed range serves again.
- `repair` cancels a change that is not committed beside such a target, or sets the source's rows aside by the map.

One case needs the hold for another reason. Before the source's step nothing is done, and the map is as the restore left
it: with those older classes, a source put back behind its target's copy empties that copy once the hold is lifted.

**Rows aside in the way of a change that a repair has taken on.** The keeper can be put back to before it
granted that change. `check` then says `blocked` and `ungranted`, and `repair` stops at once, since it cannot
bring the change on. `advice` named a repair all the same, and `clear_aside` refused to delete the rows, so
nothing ended. Now `clear_aside` takes them, and `advice` says so: the source has the range whole until the
change has opened, and once taken on it needs no grant. Of a change not taken on, a repair still comes first.

## 4. A keeper or a directory that was put back

- **The keeper compares its incarnation too.** Put back, it is **not confirmed**: `begin`,
  `commit`, `end`, `named` and `fate` answer `503` until a `repair` has confirmed it. One put back
  to before it had a map does not say "no map" either.
- **It keeps the incarnation of the directory that a `repair` confirmed**, which the directory says
  in its answer to `named`, from its own host. Another one, or none, is not confirmed. The first that
  a keeper hears of counts if it was never restored. *The version of the map alone does not tell*: a
  map put back, repaired, and then put back to a later moment goes forward, as if by a change. The
  keeper answered, and two shards served one range.
- **A directory that does not answer it is not confirmed either**, in `status` too. One that was put back answers
  nobody for 31 s. The keeper could ask it just before that ends, and `check` read the map just after: until
  2026-12-25 `check` was clean then, and a `repair` ended without confirming anything. Now `check` says `no-map`
  and `unconfirmed`, and is not complete. A policy counts it as a reading that it missed. The keeper itself never took
  such a directory for confirmed: it asks at every call.
- **A keeper that has no map says so.** Put back to before the map was set up, or deleted, it left `check` clean, and
  `repair` had nothing to do. `check` says `unconfirmed` now, and the advice is `Admin::setup(1)`, which makes the
  keeper again and leaves the map as it is, then `repair`. A map that nobody has set up reads as before.
- **Left as it is:** a directory that takes nine seconds for each answer keeps `check` at `no-map` as long as that
  lasts, since the time of the call ends first.
- **Left as it is:** a policy whose keeper has no word from its directory at the start of an alarm looks again after
  60 s and does not count that as a missed reading, so it does not stop by itself.
- It also keeps the highest version that it has seen, for a directory that does not know the
  question. That record holds the version just committed, in the bucket before the commit is
  answered: a target opens only after that answer.
- **A keeper set up over a map that has lived is not confirmed**: another one, deleted since,
  granted changes, and this one would count shards and changes from 1. A map has lived if it has another
  version than 1 or more than one entry. *That is not enough*: one in which every change was cancelled has
  neither. Shard 0 knows (`lived`): one that has seen a change, was ever put back, or holds something else than the
  whole space says yes. No other is asked: a call would make it. A shard of older code answers `404`, and counts as lived.
  **The keeper does not ask it itself.** In its first event shard 0 asks the keeper, and the two would wait for each
  other. A keeper that is not set up yet, over a map that looks new, stores nothing and answers `409`: "ask the first shard whether
  the map has lived, then set up again with its answer: an SDK from 0.19 does so by itself". `Admin::setup` asks, from outside, and calls
  again with the answer. So a `setup` that is repeated asks nobody, an older keeper is sent nothing that it does not
  know, and a caller with an older SDK is told what to do, with nothing stored.
  **It stores "not confirmed" first, then that it is set up.** These are two commits, and an upload can fall between them: the
  other way round, a keeper that dies there comes back set up and trusted.
- **A change is committed only if the map, read in that event, gives the source the very entry that it
  asked for**, and a merge the same neighbour. The version that it was asked at comes again after a
  restore, with other entries, and the commit took a range from a third shard.
- **No change begins at a directory that does not know the note**: `begin` answers `503`, and the
  source, which has fenced nothing yet, serves on and asks again.
- **`named` answers only once the bucket holds what the answer rests on**, as `begin`, `commit`,
  `end` and `fate` do. The keeper ends an uncommitted grant when its source calls in another
  incarnation, and that can be the very call that asks. A shard gives its change up on the answer: a
  keeper that died after it came back with a grant that nobody drove, and no alarm. The flush is
  in the answer, not where the grant is ended: a call made again finds the grant gone and ends
  nothing.
- **`end`** has the note taken out first, then writes its own. "Not found" there means that there
  is none.

Shards that were not restored go on serving. Nothing new is served, and no change moves, until the
operator has run `repair`. **It is told in three places**: `check` has the line `unconfirmed`, which
blocks; the advice begins with it (below); and the keeper logs a warning at the first call that it refuses for this,
and once an hour. It remembers that only while it runs, and stores nothing: a keeper that wakes says it again.

```
unconfirmed: the keeper or its directory was put back. Shards serve on, but no change can
run. Next: hold the map (WASMKEEP_SHARD_HOLD=<map>), wait 31 s, then Admin::repair(<highest>).
```

Held already, the last sentence is `Next: Admin::repair(<highest>).` Two rules for the advice, each found
by following it to the letter: the planner counts the confirmation as something to do; and a range
that nobody serves is spoken of before a change that goes on by itself.

### What each one knows of another

A fact about another actor outlives that actor's restore. So each must be compared by something that a
restore does not bring back. These are all of them, from the tables that each one stores and the calls
that it reads. **I**: compared by incarnation. **N**: by a number, with the reason why that is enough.

| Held by, and what | Compared by | The other is put back, once | ... again, to a later moment | ... deleted, and set up again | ... runs 0.18.1 |
|---|---|---|---|---|---|
| **Any**: who it is itself | **I**, the host's | it leaves, or is not confirmed | the same | a new scope: a new, empty one | does not compare; the hold protects it |
| **Shard**: whom the map names for its range | not held: asked in the same event | the keeper answers `503` | the same | the same | no word: closed, asked again |
| **Source**: how far its target is | not held: said anew in each answer | "nothing": first page | "open": [asks the map](#a-source-whose-target-has-opened) | "nothing": first page, or `lost` once it cleaned | as today |
| **Source**: that its target holds the copy, before it deletes a batch | the copy's own name: change, range, round and the **random** id of its last page | another copy, or none: deletes nothing | the same copy: right to delete | none: deletes nothing | the same |
| **Target**: its source | **I**, with each call | an older one is refused; a newer one has left the change | the same | another scope: refused | the host says it for any code |
| **Shard**: the highest change it has seen and ended | **N1** | | | | |
| **Keeper**: the directory | **I**, and the version | not confirmed | not confirmed | not confirmed | version only; nothing begins or is confirmed there |
| **Keeper**: the source of its grant | **I**, stored with the grant | an uncommitted grant ends; a committed one is the target's | the same | the same | the same |
| **Shard**: the keeper | **name only**. It holds nothing that a keeper told it before: it asks in the event, and one that is not confirmed answers `503` | `503` | `503` | `503`, or a new map's keeper with a new map | no word: closed |
| **Keeper**: that the map has never lived | version 1, one entry, **and shard 0's word** | brought by the caller of `setup`, once | the same | the same | `404`: lived |
| **Keeper**: the target of its grant | **name only**. It is never told to serve or to delete on it; it asks (`fate`), and can end the change only when the source is gone | in no change, or it had opened | it had opened | empty: the source copies again, or `none` | never asks |
| **Keeper**: the map that a change was asked for | the version **and the entries** | the commit is refused if they differ | the same | the same | the same |
| **Keeper**: the last request of each shard | **N2** | asks above it | the same | the same | the same rule since 0.17 |
| **Keeper**: which change ended last | **N1** | | | | |
| **Keeper**: its next shard number | the highest shard that exists, given to `repair` | | not confirmed until a `repair` has raised it | | |
| **Keeper**: sizes, for the policy | version and time. It only proposes: the shard and the grant are checked as for any change | a needless proposal | the same | the same | the same |
| **Directory**: its owner | **name only** | not confirmed | the same | not confirmed: the rule of `setup` above | trusts it: that keeper must not be deleted alone |
| **Directory**: the last change, its answer, the note | **N1**; the keeper also compares the entries | `raise` settles the note | the same | the same | leaves the note: `status` says ended |
| **`repair`**: a shard that it read | **I**: each step names it, another one refuses, and the plan is made again | refused | refused | refused | the step's own checks: change, range, state. None deletes |
| **`repair`**: the directory and the keeper that it read | **I** of both, and the version, in `raise` | refused | refused | refused | refused: nothing is confirmed there |
| **Operator**: the rows aside that were looked at, before they are deleted | **I** and the count | refused | refused | refused | the count is **not compared** at all |
| **Operator**: the list of newer rows that was accepted | the list, **with the incarnation of each shard on it** | asked again | asked again | asked again | |
| **Operator**: the highest shard number | what `actor list` prints. Too low, it shows only if the map or its note names a shard above | | | | the same |
| **Client**: its copy of the map | version, as a hint. A shard decides by its own ranges, and a refusal has the map read again | one more reading | the same | the same | the same |

- **N1, the number of a change.** Nothing gives the same number twice: `raise` sets the next one past every
  number that a shard has, **and past the clock** in milliseconds. A restore comes later than what it brings
  back, and a map makes less than one change per millisecond. Without the clock, a number that everybody who
  knew it was put back from came again, and one of them, put back once more to a later moment, took the new
  change for its own.
- **N2, the number of a request**: the same, by the asking shard's clock, since 0.17.
- **Both rest on one assumption**: two nodes' clocks differ by less than the wait of a restore (31 s). The leases of a
  cluster already allow no more than 1 s ([running a cluster](../cluster.md)). Were it broken all the same, a number
  could come again after a restore: the change that got it ends at once ("stale: that change has ended"), or a target put
  back a second time serves the rows of its own earlier change, with the newer ones aside, where `check` names them.

**What no comparison covers.** *The keeper, the directory and shard 0 deleted*, while other shards exist: nobody is left who can say
that the map has lived. It looks like a new one, gives everything to shard 0, and an old shard serves beside it. Delete
the other shards first: the guide says so, and in 0.19 `wasmkeep actor delete` refuses it, as `actor restore` knows an
actor of a map today. 

**While a command runs**, a shard can be put back between the reading and the last call. Every step of `repair` and
every batch that `clear_aside` deletes names the incarnation of its shard. A batch rests on another shard too, the one that
serves the range: the call names that one's incarnation as it was read, and the shard asks it again before each batch.

**A keeper or a directory that ends itself** (`delete-self`) leaves no mark of an operator, so `actor restore` cannot
tell that its list of changes was forgotten. Nothing in the SDK does that: neither a shard nor a keeper calls it, and a
directory deletes itself only for its owner, which for a sharded map is the keeper, and the keeper never asks. It takes
an app that calls it by hand in its own keeper class; the deletes that an operator makes are marked.

## 5. `repair`

It reads every shard, the keeper and, through the keeper's `status`, whether the keeper is
confirmed and the map's note. It refuses before its first step if a shard was silent, if the
highest number does not match the shards read, or if the note is open and **names a shard above
that number** (its source or its target). Then, in this order:

1. **Every shard that serves what this map gives another sets it aside**, whatever change it is in.
   Those were not put back: they serve under a later map than the restored one.
2. **`raise` confirms the keeper.** Its body is written by one function of the SDK
   (`repair::Raise`), for every caller:

   the highest change and shard numbers, what was read of the map, and the incarnations of the directory and of
   the keeper that said it ([the bytes](#the-bytes)).

   A body of the first two only is from an older `repair`: it raises the counters and confirms
   nothing. The keeper has the directory asked first: its version is `map`, or the step is refused.
   A note open for a change that no shard is in has ended, and is taken out. An unknown one is
   noted, running with both names, or ended. **Then, in one transaction, the counters and the
   confirmation.** A body cut short is refused. **An older directory: refused**, "the directory still
   runs the version before; repair again once the deploy has reached it".
3. The restored shards come back by themselves, and the plan goes on as in ADR 0049, with one
   order everywhere: before a change is taken on to its commit, every other server of its range is
   set aside. **`abandon`** (a grant whose source is in no change) has the note taken out first, then
   ends the grant: the map may hold that change.

*Proven needed:* confirmed before the others were set aside, a restored shard came back beside one
that still served.

**It says which rows the map leaves behind, before it does anything.** A directory put back to before
a commit has lost the note with the change: the map is the operator's word, and the newest rows can
be on a shard that it does not name. So for each range `repair` compares the shard that the map
names with **every other shard that has rows there, whatever the state of its range**. If another has a row
that the named one *lacks*, or has *under a lower version*, or *under the same version with another value*, it stops
with that list, with the incarnation of each shard on it. It goes on only when called again
with that very list, for the same incarnations of both shards. It looks again before each later plan and at its end, and stops on
whatever the list does not cover.

**An older map over shards that serve.** Only the directory was put back, to before a split. Nothing is wrong with the shards, and
yet a `repair` that keeps this map takes their ranges out of service, and leaves the newest rows aside. The way out without a loss is to put the
directory forward again, so `check` says that first, and `repair` says it with its list, before anything is accepted: which ranges
serve now, that nobody serves them afterwards, and the command, to be copied:

```text
wasmkeep actor restore directory/shard:users --app TENANT/APP --bucket BUCKET --at 2026-12-24T12:01:59.596Z
```

- **How it is known.** A shard serves on a map's word only. One that is in no change and serves what this map gives another had it from a later
  map. The keeper lists the change that gave it. If the last change that names this shard took the range *from* it, or the
  keeper does not know the change, nothing is offered.
- **The moment** is 31 s after the keeper's last change ended: nearer than 30 s to a change, `actor restore` refuses it. The map
  of that moment is a later one than this, whatever was put back.
- **For how long.** A restore is a new write and leaves the history as it is, so the moment stays for `--history-retention-secs`
  after the restore (an hour by default), whatever the directory has written since. The SDK cannot see the history. Once the
  moment has been collected, the command refuses, says that it is older than the retained history, and changes nothing. The advice says that too,
  and what is left then: the list, and the way with exports.
- **A change that has not ended.** A source past its commit says to whom it gave its range. If the map names another shard for it, the map is
  from before that change, and `check` says to put the directory forward to a point where it gave the range to that target. It
  gives no moment: the change has no end yet. (Before, the advice named the shard of the old map, which took no part in the change.)

- **Key by key, always.** To compare the newest version alone, where the named shard has the whole range, is
  cheaper and is wrong: a shard put back *earlier* that has taken writes since lacks rows under its newest version.
- So it stops for keys that a client deleted and an old copy still has: 486 of 2,820 cases in the model, every one of
  them for that. An operator who is stopped that often clicks through, unless the list lets them judge. **So it shows, for
  each range**: the two shards; how many keys are *older* on the map's shard, how many have *the same version and another
  value*, how many are *not there*; and the first 100 keys, each with both versions, **those that are only "not there"
  last**. With it the sentence: *a key that a client deleted looks like this; compare it with an export of the map's shard
  from before the restore.* A row keeps no time of its write, so there is none to show.
- **What it cannot tell**: the last write of a key under a *lower* version than an older one's. Such rows are aside, and
  the line `aside` names them, always.
- **What was accepted is not shown again.** The keeper keeps it, by the incarnations of both shards (the last 200; an older one is forgotten, and shown again), and
  `status` gives it back. While neither is put back, the rows that nobody serves do not change. Otherwise each `repair`
  would stop for the same old copy until somebody clears it, and an operator who accepts the same list each time stops
  reading. The advice for a range aside still says: clear it.
- **Every clean end asks for the list**, that of a `repair` whose hold was lifted under it included: it does nothing more,
  and it had called a map clean with newer rows aside that no list had named.
- Left out: a copy that the map's own shard is sending in a change that runs; rows on their way to the named shard, by a change that runs or a move of this plan; the **same value** under
  another version; and a key whose **time to live** has passed. Such a key stays in a range aside, where nothing is
  purged, and goes once the range serves again or is dropped.
- **The other way round it is silent**: a key deleted *last* on a shard that the map does not name, and still there on the
  one that it names, comes back with the map. Nothing marks it ([alternatives](#alternatives)).

Two calls carry it. **`beside`**, from whoever repairs to the shard that has the rows: `lo hi`, the named shard, and the last key
and point of the page before. It takes at most 200 rows or 256 KiB of keys and data at a time, and answers `gone older other
newest`, then `n` and `n` times `key how here there`, then `more`, and with it that key and point. For each page it asks
the named shard **`have`**, which serves only another shard of the map: `n`, then `n` times `key version data`, answered with `n`
times a word and the version there: `0` the same, `1` the same version and another value, `2` lower, `3` higher, `4` nothing.
`data` is what the store keeps of the row without its version: for the key-value store the value and its time to live. **The
data itself, not a digest of it**: two values can be made to share a weak one, and no SDK carries a strong one. (The model
sent a digest.) Both calls only read, held or not.

The list was in the model as the shards' own code, with the operator who accepts it, and each
repair that ended clean was checked row by row against it.

**It waits for a move only while nothing in the report says that waiting is in vain.** Rows aside in the
way of the move: it ends there, and the advice names the call that clears them. A range `lost` or `stale`:
it refuses, with what mends it. A keeper not confirmed: that first.

### What `check` promises when it says clean

> **Every range is served by the shard that the map names, and by no other, or moves in a change that a
> line names. Wherever another shard has a newer row, a line names that shard and the range. And
> nothing is half done that no line names.**

It says nothing of rows that only a history or an export has: a shard restored to an old moment serves
old rows, clean, if no other shard has newer ones. "Newer" is by the row's version, and leaves out what
a client deleted. Under the hold it speaks of that moment: run `check` again after the lift.

**A shard in a change with no `op` yet asks for one, and the keeper's grant counts as its own only if the
shard has not ended that very `op`.** Otherwise it asks for another, and the grant is nobody's: the
line `grant`, and `repair` abandons it. A keeper put back to a split, beside a merge that the same
shard asked for since, was called clean, and no change could run.

**`status` says "ended" of a note whose `op` this keeper knows to have ended**, if it is confirmed. A
keeper of before the note, beside a directory that has it, ends a change and leaves the note: the
next question to the keeper takes it out, and `check` has nothing to say of it.

Two new lines keep it true. Without them, a repair ended clean with the newest rows of a range on a shard
that no line named.

| Line | When | |
|---|---|---|
| `noted OP` | the map notes a change that no shard is in: one of its two was put back, and the other ended it with a keeper that had never heard of it | blocks; `repair` takes the note out |
| `waits S RANGE` | a range that is `closed`, in no change: its shard was put back, and waits for the map's word | does not block |

**The model asks for this sentence each time anything reads a clean report**, in every walk. An implementation
should keep that assertion in its own tests: it is what an operator lifts the hold on.

## 6. What goes, and what stays

Rows are deleted first-hand only: a source deletes on its target's `200` to its own `open`, which
names the very copy: the change, the range, the round and the last page.

| Rule | Released | Fate |
|---|---|---|
| A target answers with **fewer pages than it had confirmed**: the copy starts again | since 0.17 | **stays**. It is first-hand. Without it, a source sent a refused page for an hour |
| A source finds pages that it never sent, or a later round, and empties the target | since 0.17 | goes: a restored source is in no change |
| A source works out, from what its target says, which of the two was put back | no | goes |
| A target keeps a copy because another incarnation of its source called; remembers that it was put back | no | go, with the line `kept`. `behind`, which 0.18.1 has too, stays: a source that is behind its own change |
| A target refuses an older incarnation of its source; a `reset` names the copy that it empties; a page names the page before it; `open` names the copy | no | **stay**: each guards a deletion |
| `ended` proves nothing to a source that cleans | no | **stays** |
| The map asked again before a held range is released | no | **stays**: the rule of section 2 |

"No" was never released. The lines `unconfirmed` and `noted` are new and
block; `waits` is new and does not. The policy of automatic splits reads the same report, note included. `two`
stays: an older shard can still serve beside another.

The token of a copy stays: a `reset` names the copy that it empties. It guards against a late call only while the target was not put
back. The token is in the target's own database, so an earlier copy comes back with the token that a `reset` of its past names. After
a restore it is the leaving that guards: the target is in no change, and its copy is aside.

**Two rules matter only beside older code**, as far as anybody has found: that a target refuses an older
incarnation of its source, and that a keeper keeps the highest version of the map that it has seen. A map
all of 0.19 is covered without them, by the leaving and by the directory's incarnation. They stay while
0.18 can be a neighbour. Whether they can go is a question for a later release that no longer has one.

## 7. Moving an existing map over

- **Let a running change end before the deploy**, and stop the policy. A shard with the new code beside a keeper that
  has not got it yet has no word to serve by: a range that it had fenced stays closed until the keeper is rebuilt.
- **A keeper or a directory that was restored at any time in the past is not confirmed after the deploy**, since nobody
  can say what came of it. One `repair` confirms it. Until then the shards serve on, and no change runs.

- **Nodes first, then the SDK.** On a node that gives no incarnation (before 0.19), **every shard and
  keeper answers `503`** and stores nothing, so nothing is lost and the deploy is undone by
  deploying the version before:

  `this node runs a version of WasmKeep before 0.19, which a sharded map needs on every node:
  upgrade the nodes, or deploy the version before`

  There is no second set of rules for such a node. **The deploy itself does not refuse.** A component
  could carry the word `restore-wait` in a custom section for `wasmkeep deploy` to read, as it reads
  the world that `wasi3` needs. In TypeScript the build knows whether the bundle has a shard. In Rust
  the section of a library is linked into every actor that uses the SDK, sharded or not: tried. It
  can be added when an app can say it.
- **From the SDK of 0.17 straight to 0.19.** Nodes go one minor at a time, but an app built with the 0.17 SDK runs on every node up to
  0.19, and its owner may rebuild it with the next one. So what that SDK left must be read right or refused with the way
  out, never misread. Its rows and records are read. Its shards may still run beside new ones during the deploy: they do not
  say that they are held, so a new target deletes nothing for them under the hold, and `repair` says to finish the deploy first. A keeper
  of 0.17 does not know `named`: a new shard serves on what it serves, and opens nothing. *Not in the model*; tested on the SDK of
  the tag.
- **While both versions run**: a source of 0.18.1 beside a target that was put back twice still asks for ever, until
  it is rebuilt. A new source beside a keeper of 0.18.1 gets no word to `named`, stays closed and asks until the
  keeper is rebuilt.
- **`wasmkeep dev` of 0.19 gives a value**, and stays the same as long as its data directory. **Unit
  tests** of an app do not meet this, unless they drive a shard with an `Env` of their own: its
  `var("WASMKEEP_HOST_INCARNATION")` must answer, `test.0` will do.
- **A deploy reaches one actor after another**, and needs no hold. Beside the released 0.18.1, each actor
  with the new code at its own moment, some back once, some for good: in 20,000 histories of two
  changes each, with calls lost and repeated and actors dying, no write was lost, and once the deploy was over every change had
  ended and every range was served ([more](#beside-the-released-0181)). All 14 mixes of source, target, keeper and directory were met in the middle
  of a change.
- **A keeper that was ever restored** before the deploy is not confirmed after it. Shards never
  restored serve on; those restored once wait, closed, for one `repair`. If it was, plan a hold and
  a `repair` with the deploy.
- **A shard that was ever restored** leaves at its first event, and is back in the same one, but between a
  commit and its target's opening: then the range waits for the operator (4 of 242 moments). Let a
  running change end before the deploy.
- **Until every actor of the map runs the new SDK, a restore is not covered.** ADR 0049's procedure stays
  the documented one, and stays right after it.
- **A whole app restored from a backup** renews every scope: every member leaves, and the map serves
  nothing until it is repaired. The guide must say that the hold and the `repair` are now required.

| SDK | Runs shards | Needs |
|---|---|---|
| Rust | yes | all of it |
| TypeScript | yes | all of it, against vectors from the Rust one: the table of section 3 (before, after), the answers of `named` at the directory and at the keeper, `status` and `raise`, the plan |
| Go, Python, C, Zig | no: `check` and `repair` where they have them | read `unconfirmed` and the note in `status`; the plan's first part and its refusals; the body of `raise` |

## 8. The price

Histories, of 1,200, in which the shard that the map names serves the range at the end with no
operator. "Without" is the last set of rules that worked it out from what others answer (never
released), on the same generator, in samples of 150 to 500.

| Put back, with no hold | Without | This record |
|---|---|---|
| The source of a change, once | about 1,102 | 1,115 |
| The target, once | about 1,075 | 979 |
| Both, up to twice each | about 880 | 789 |
| The keeper or the directory, once | about 1,104 | 972 |
| The source, and the keeper or the directory | about 1,096 | 638 |

One restore of either member of a running change, at each step, to each step before: 452 cases.
325 end and serve with no operator, and in no other is a row lost. **Dropping the target's half copy**
on its source's word would win back about a third of what the target loses, for one more call and
one more place that deletes rows: left out.

- **Requests:** per change, one durable write (the note's end) and two questions more than today; one
  question per restored range. None per client request.
- **Storage:** one small row per member. **Time:** about 31 s per `actor restore`.

### Left out: dropping the half-received copy

The largest part of the target's price is its half-received copy: aside, it blocks the
next one. If its source still has every row that it sent, the copy is worth nothing, and
the target could delete it. The proof would be first-hand: in the event that deletes, the
target asks its source, by the incarnation that it stored with the copy; the source says yes
only if it is still that one, still in that change, and holds the whole range.

- **"And it has not sealed" does not help at all.** In every case where the range was left
  with no server, 70 of 70, the map named the target already, so the source had sealed.
- **"And it has deleted nothing" is as safe, and helps a little:** a source that has sealed and
  not begun to clean still has all it ever sent. Over 201,600 histories it cost no row.

| Put back | Without | With |
|---|---|---|
| The target, once | 989 | 1,025 |
| The target, up to three times | 982 | 1,019 |
| Source and target, once each | 923 | 927 |
| Both, up to twice each | 789 | 787 |

It wins back 36 of the 86 that the target loses, and nothing where both go back. For that it
adds a call, and one more place that deletes rows. **Left out.** It can be added later without
changing anything else.

## What was run

The Rust shard model: the real handlers of shards and keeper, and the map's own transition function,
over simulated storage, calls and time. **The directory's handler for the three questions was not run:
it exists in the model only.** Nor were the host's part, and the warning and the
health line.

Every kind of walk, with the promise of [section 5](#5-repair) asserted in each. The sizes are those of the full runs. After
the last changes of the rules (a listing and the keeper's alarm compare; the list carries the data; a change whose name is no
number), the walks with the wrong operator and the planted stops ran again in full, and about a tenth of every other kind. In all three runs no row was lost and no range had two servers. One history of the last run failed in the model itself, which
could not put a shard back in the middle of an event of the keeper; mended, it passes. **The two-step `setup` of
[section 4](#4-a-keeper-or-a-directory-that-was-put-back) is later than these runs**, and has tests of its own.

| Walk | Size | Result |
|---|---|---|
| **Random histories**: 14 kinds of restore, alone and together, up to three times; calls lost, late, repeated; actors dying | 21,000 | no row lost, never two servers, no row missing where a range is served |
| ... with **an operator who does the wrong things**: the hold on and off at any moment, a repair cut off, two at once, a shard put back between two steps of a repair, the wrong one put back | 8,400 | the same |
| ... with that operator **and a policy** that splits and merges meanwhile | 8,400 | the same |
| ... with the policy alone | 8,400 | the same |
| **Every combination** of the steps that each actor was ever at, held and not | 56,544 | the same |
| **One** put back, at each step to each before, then `repair` | 1,270 | the same, no old rows served. Without the note: 12 |
| **Two or more** put back, beside a live change or all of them, in a split, a merge to either side, a split merged back, two splits | 8,590 | the same; every `repair` ends |
| **The same one put back twice**, to each pair of moments, the second time at each state that the map goes through after the first, with a repair between and without | 22,600 | the same; every change ends |
| **The directory and one member** put back a moment apart, in either order, the second at each state after the first: a whole map restored one actor after the other | 13,046 | the same; every `repair` ends |
| **The directory with the target**, after the target was put back once before its copy: in either order, at each state; also with a map that gives the source a part, and once the change has ended | 4,330 | the same; no row on a shard that the list did not name |
| **The whole map twice**: all put back and repaired, a write, then all to another moment, earlier or later, in each of the 24 orders | 12,300 of 51,168 | the same |
| **A part of the map the second time**: all put back and repaired, a write, then one, two or three of the four to another moment, in every choice and order | 12,245 of 85,280 | the same |
| **Anything twice**: every member put back up to twice, or the keeper or the directory deleted and set up again, with writes, events and repairs between; to moments of the history before, or after its own first restore. Drawn, not complete | 12,000 and 8,000 | the same |
| **Back, another line, and forward**: the directory back, a `repair`, another change of the new line stopped at each step or ended, the directory forward to each map of the first line | 720 | the same |
| **The map alone put back**, to each quiet moment, and an operator who follows the advice from `check`, from the list, or after such a repair, held or not | 60 | forward in 48: every key served with its last value, no export needed. In 12 the history was gone: every value back by the exports |
| One test for each rule of the table in section 4, and a keeper that dies at each step of `setup` | 11 | each fails with its rule taken out |
| **Planted stops**: one actor stopped once, at every third of its first 60 calls and statements, in a sample of the cases above | 36,072 | the same |
| ... the keeper between the directory's commit and its own record | 48 | no old rows. By its own record: in 24 |
| **Late calls**: every call ever sent to an actor, once more, just after its restore | 20,762 | the same |
| **The advice followed** to the letter, by an operator who does nothing else | 7,014 | clean in 6,989, left to the operator in 25, at most 7 steps |
| **Beside the released 0.18.1**, each actor with this code at its own moment | 20,000 | once the deploy is over, every change has ended and every range is served |
| **Deployed** over a map and a change that 0.18.1 made, at each step; one shard put back after or none | 1,880 | no row lost, never two servers |
| **Rolled back** to 0.18.1 at each step, for a while or for good | 2,420 | the same |
| A keeper put back while the directory runs the code of before | 976 | the first `repair` is refused, the second confirms. No row lost |
| `repair`'s comparison of rows | 2,820 | [section 5](#5-repair) |
| `raise` with a shard silent, or the highest number too low | 2,400 | a note of a change that a shard is in was never taken out |

**On nodes**, with the released command and the sharded example: a map split, its directory put back to before the split and forward again by the
command that `check` printed; clean, and every value written after the split is served. And an actor put back that then wrote 70 times: the
moment before its restore is read as it was within the retention window, also after a compaction, and is refused after it.

Each check was shown able to fail, by taking its rule out. **Left out**: the keeper, the directory and shard 0 all deleted, where two shards can serve.

**Where the model stands in for the host, and could not see a fault.** Three such faults were found by the first who built from it, in
code that every walk had passed: a listing and the keeper's alarm did not compare, and the keeper was never told who called.
These are for tests on real nodes: the incarnations, the actor's own and the caller's, and that `on-init` has none; each kind of first
event after a restore (the model compares at the very moment of it); that a restore leaves the alarm; **two chains of calls that wait for each other** (the
model runs one event at a time; [the pairs](#a-restored-shard-that-nobody-calls)); an upload between two commits that belong together; the
hold, which a deploy does not set everywhere at once; the directory, which never dies in the model; and time, which passes
only between calls.

### Beside the released 0.18.1

Each actor of the model runs the released SDK or this one. **Run on the final code of the SDK, commit
`8e1e7aa5`, on 2026-12-24: all as it should.** The released SDK is no part of the repository: the script below takes it from its tag.

The keeper's `fence` and the shard that asks once a second came after that run. With them the three tests ran again, shorter: 40 random deploys, the 16 mixes and
`setup`, beside 0.18.1 and beside 0.17.6, all as it should. `scripts/released-sdk.sh TAG` makes these runs: do so after each change of what members say to each other.

- **Each mix, for a whole change**: all 16 of source, target, keeper and directory, a split and a merge back, calls lost, late and
  repeated, 12 seeds of each: 384 changes. It ends within the mix, but in two cases, and there once all have the new code. New keeper, old directory: no
  change begins, every range is served. Old keeper, new target: the change is committed and never opened, and the range has no server.
- **A deploy at random**: each actor changes over at its own moment, some go back once, a third of the histories go back for good, and `setup` is called
  again meanwhile by callers of both versions. 20,000 histories (seeds 10000, 20000, 30000 and 40000, 5,000 from each): no write
  lost, never two servers, and once the deploy is over every change has ended and every range is served.
- **`setup`** in 16 mixes of the keeper, shard 0 and the caller, over a new map and over one whose only change was cancelled: set up, or refused with
  what to do and nothing stored. The new keeper trusts a map only on the word of a shard 0 of this code. The released keeper trusts any, as it
  does today, and its first change can get a number that shard 0 has seen: that one ends at once, the next does not.

**This walk was weaker than we thought.** It judged a history only at its end, when all actors run one version again and whatever stood
still is loose. Faults planted in what the two versions say to each other passed it. The first of the three above was made for that, and catches them:
a target that refuses an `open` which names no copy, as 0.18.1 sends it, and a keeper that takes no notice of what shard 0 says, each planted in
the final code, fail it and the test of `setup`.

## Alternatives

- **A mark where a key was deleted**, so that the list need not stop for it. A delete would leave the key, its point and
  its new version, without a value: no more writes than today, and some 40 bytes and the key for each deleted key.
  It must travel in a copy, as deletes do while a range moves, and be cleared after a time by the alarm; an older
  history than that time stops as today. A map in which keys come and go would carry one mark for each key deleted in
  that time: at a thousand deletes a second and seven days, about 600 million. Not now; a time of a few hours, or marks
  only while another shard has a copy aside, would cost much less.
- **More rules about what other actors answer**, and which of them was put back. It is what we did first.
  Each closed one schedule, and a longer search found the next. Then the keeper worked out from its
  own record which change runs, and `repair` told it of one it forgot: three rules for one question,
  and a crash that needed no restore. The note replaced them.
- **The shard holds itself after a restore**, and an operator lifts it. Simple and safe: 463 of 1,200
  histories served again with no operator, against 1,190.
- **A refusal of any restore that is not held.** The host does not know what a map is.
- **A barrier in the host over every actor of a map**, which pins the state before the restore. It would
  close what [section 9](0058-a-restore-brings-back-rows-not-rights.md#9-what-the-model-cannot-see-and-what-stays-open) leaves, for one batch that `check` reports.
