# 0058. A restore brings back rows, not the right to act

- Status: section 1, the host's part, **accepted and built in 0.19** (2026-12-23).
  **The rest is proposed, and nothing of it is built.** The rules for shards ran in
  the Rust shard model only ([What was run](#what-was-run)). Statements marked
  *(not run)* rest on reading.
- Milestone: section 1 in 0.19. The rest: none yet.
- Issue: [#940](https://github.com/WasmKeep/wasmkeep/issues/940) for the
  [host's part](#1-the-host-a-contract-of-its-own), which stands alone and can be
  built first.
- Follows: [ADR 0049](0049-sharding-on-the-directory.md), sections 3, 5 and 9, and
  its amendment of 2026-12-22 (the host says which incarnation calls).
- Amends, when built: ADR 0049, section 9 (after a restore) and section 5's guard;
  the reopening of a range in section 5 asks the map first.

## Context

An actor's database holds two things: its rows, and what it may do with them. For a
shard of a sharded map (ADR 0049) the second is a row that says "I serve this range"
and another that says "I am in the middle of this change". `wasmkeep actor restore`
rewinds both. The actor cannot see that it happened.

So a restored shard goes on as it was. The simplest case takes one restore:

1. A split is long over. The upper half of shard 0 belongs to shard 1.
2. Shard 0 is put back to before the split. No change is running, then or now.
3. Its database says that it serves the whole range. It answers `200` to a write in
   the upper half, and so does shard 1.

No rule about splits can stop that: none is running. Rules that look at the answers of
*other* actors, and conclude from them that somebody was put back, always leave a
case out: each of those actors can have been put back too. Each such rule we wrote
closed one schedule, and a longer search found the next.

The way out of the circle is not a better guess. It is to have the actor **know**.

### Words

- **Map**: the directory's list of ranges, each with the shard that has it. The
  **directory** is an actor that keeps it; the **keeper** is the actor, one per map,
  that changes it and answers for it.
- **Member**: a shard or the keeper. The directory is not one: it runs no code of this
  record.
- **Change**: a split, a merge, or a repair's move. The **source** gives a range, the
  **target** receives it, in **pages**. The source **fences** the range (`closed`),
  **seals** the copy with its last page, the keeper **commits** the change in the
  directory, the target **opens** the range, and the source **cleans** its rows.
- **Incarnation**: the host's name for one stretch of an actor's history that no
  restore and no delete cut: `<scope>.<n>`, with `n` the restores so far (ADR 0049,
  amendment of 2026-12-22).
- **Hold**: a configuration value under which the shards of a map answer no client
  while an operator restores and repairs.

## Decision

**A restored member has its rows and no right to act on them.** It stores the
incarnation that it last ran as, compares it with the host's in every event, before
anything else, and if they differ it leaves everything: it serves nothing and is in no
change. It comes back only by the word of the map.

This needs two things of the host ([section 1](#1-the-host-a-contract-of-its-own)),
one rule for who may serve ([section 2](#2-who-may-serve-one-rule)), and a few lines in
each kind of member ([sections 3 to 5](#3-a-shard-that-was-put-back)).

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

One field is new in version 3: `hold <seq>`, for an actor of a sharded map that is held. The
command judges the map as it is, and the request can wait up to 50 minutes: a hold lifted
meanwhile lets a split move the rows. `seq` is that of the app's `current` when the command
looked; every deploy and rollback raises it. The node reads it before it closes a socket, and
again just before the replacement, when no event of the actor runs. Another one: refused,
nothing replaced. Unreadable: left for a later pass. A hold that a node's own `--env` lifts is
not seen.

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

## 2. Who may serve: one rule

> **A shard starts to serve a range, or serves it again, only if the map, asked of the
> keeper in that same event, names it for the whole of what it opens.**

No answer given before, no clock, no other shard and no report stands in for that
question. Without an answer the range stays as it is, and the shard asks again. In the
code this is one function: it alone writes `serving`, and it takes a value that only
the asking can make, so a new path cannot leave the question out.

| A range starts to be served when | On whose word | If the keeper does not answer |
|---|---|---|
| a target opens a copy: a split, a merge | the map, asked by the target, for all of the range; and the copy is the one its source names, sealed | not opened; its source asks again |
| a target opens the copy of a repair's move | the same. The move changes no map, so its commit is no evidence | the same |
| a source reopens a fenced range: its budget ran out | the map, asked by the source | stays closed, asked again |
| a source gives up, or an operator cancels, or the commit failed | the map. All of it: served. A part: that part, the rest aside, in one transaction. None: aside, once the target has dropped its copy | stays closed |
| a range that serves again is released, once the bucket has that fact | the map, **again**: it can be a later event, with a restore in between | stays closed |
| a restored shard comes back ([section 3](#3-a-shard-that-was-put-back)) | the map, for each range whose rows are whole | stays closed |
| `repair` opens a sealed copy, or forgets a change whose range is closed | the map, asked by the shard. The report that the plan was made from is an answer given before | the step fails; run `repair` again |
| `clear_aside` reopens a range that the map gives this shard | the map | refused, asked again |
| `clear_aside` reopens a range that the map does **not** give it, for lack of a complete copy elsewhere | **the operator's.** The one exception. The map is held, and the shard asks every other shard whether it serves any of the range | refused |
| shard 0 is born | its own: there is no map yet | |

Two things are not a start. A shard that dies and comes back from its bucket serves what
the bucket says, if its incarnation is still the same. And a range already served stays
served when the map later gives it away: its change, or a repair, takes it out.

**Who stops serving:** a source at its fence; a restored shard, at its first event; any
shard that `repair` sets aside.

## 3. A shard that was put back

One value per shard: the incarnation that it last ran as. In every event, before it
answers or does anything, a shard compares it with the host's.

**They differ.** In one transaction, with no call to anyone:

| What it has | becomes | because |
|---|---|---|
| a range it serves | `closed` | its rows are whole, as of the restore's moment |
| a range fenced as a source, not cleaning yet | `closed` | its rows are whole **as of its fence**. Its target can have taken writes since; then the map names the target |
| a range it had begun to clean | `aside` | some of its rows are gone |
| a copy it was receiving | `aside` | some of its rows never came |
| the row of its change, and the keys written during it | deleted | it is in no change |
| the stored incarnation | the host's | |

`aside` keeps the rows and serves none of them; an operator exports, compares and clears
them. Nothing is deleted.

**Then it asks the map** for each `closed` range that no change explains: served if the
map names it, aside if not, part by part. That is the rule of section 2. Until the keeper
answers, the range answers as a closed range does, and clients wait and ask again.

A range that comes back can therefore be older than what another shard held. After a restore
of the *directory* that is what the operator asked for: the map names the older holder. The
newer rows were set aside by the `repair` ([section 5](#5-repair)), and `check` lists them.

**They do not differ:** one comparison, no call, no write.

**The host says `none`:** the shard goes on as before this record.

**It has stored nothing yet** and the host's value ends in `.0`: it stores it and goes on.
It ends in anything else: it was restored at some time, before or after this code first
ran, and nothing tells which. It leaves, as above. If it was long ago the map names it,
and it comes back at once.

## 4. A keeper or a directory that was put back

The rule of section 2 is as good as the keeper's answer. A keeper that forgot a commit,
or a directory that did, gives an answer from the past.

- **The keeper compares its incarnation too.** If it differs it is **not confirmed**: it
  refuses `begin`, `commit`, `end` and the question of section 2 until a `repair` has
  confirmed it.
- **It keeps the highest version of the map that it has seen**, and refuses the same calls
  while the directory answers a lower one. The directory needs no code of its own.
- **That record holds the version it has just committed, in the bucket before the commit is
  answered.** A target opens only after that answer, so a directory put back behind it is
  always found out. *Proven needed:* with a record of what it had read only, two shards
  served one range in 10 of 1,800 histories.

Shards that were not restored go on serving. Nothing *new* is served, and no change
moves, until the operator has run `repair`. That is on purpose.

**`check` and the advice say it in one line**, at the top:

```
unconfirmed: the keeper or its directory was put back. Hold the map, wait 30 s, then run repair.
```

## 5. `repair`

`repair` confirms the keeper, and the order matters:

1. **First, every shard that serves what this map gives another sets it aside**, whatever
   change it is in. Those shards were not put back: they serve under a later map than the
   one restored.
2. **Only then is the keeper confirmed**, its counters raised past what any shard has seen,
   and its record set to the directory's version.
3. The restored shards then come back by themselves, and the plan goes on as before.

*Proven needed:* confirmed first, a restored shard came back beside one that still served.

The same order holds in every plan: **before a change is taken on to its commit, every
other server of its range is set aside**, whether it is in a change or not. ADR 0049's
plan does that for some of them. On 0.17.6 and today, two shards can serve one range
between two steps of a repair; the hold hides it from clients.

A repair can be stopped between two steps. If it stopped after "aside" and before the
commit, nobody serves the range: `check` says `none`, with the rows listed as `aside`,
and the next `repair` goes on *(what the lines say there was read, not tested)*.

## 6. What goes, and what stays

### Rules

"Allowed by": the runs in which the rule was off, with no row lost, never two servers and
nothing served incomplete.

| Rule | Released | Fate | Allowed by |
|---|---|---|---|
| A source finds its target's copy *behind* its own count of pages, empties it and starts again | since 0.17 | goes | 403,200 histories, 37,696 combinations |
| A source finds pages that it never sent, or a later round, and does the same | since 0.17 | goes | the same |
| A source told that its change has ended, or that its target serves, works out which of them was put back | no | goes | the same |
| A target keeps a copy because another incarnation of its source called | no | goes, if the run allows it | **still running** |
| A target remembers that it was put back during a copy | no | the same | **still running** |
| A target refuses an older incarnation of its source | no | the same | **still running** |
| A `reset` names the copy that it empties | no | the same | **still running** |
| The second question to the map, before a range that was held is released | no | the same | **still running** |
| A page names the page before it; `open` names the copy | no | **stays**: rows are deleted on it | |
| `ended` proves nothing to a source that cleans | no | **stays** | |

A rule goes only once no shard of a map runs an SDK from before this record: beside
an older one it still does its work.

**Rows are deleted first-hand only**, and that does not change: a source deletes on its
target's `200` to its own `open`, which names the very copy: the change, the range, the
round and the last page.

### Lines of `check`

Seen in the experiment's reports: every line but these four.

| Line | Fate |
|---|---|
| `behind S OP` | goes: a restored source is in no change |
| `kept S OP`, with and without `ends` | not released; not needed |
| `two` | **stays**: a shard with an older SDK can still serve beside another |
| `unconfirmed` | new, blocks |

A shard whose SDK does not know this record says nothing of itself in `inspect`. `check`
names it, because a restore of that shard is not covered: `older S`, which does not block
*(not run)*.

### Proven needed, and kept without proof

| Part | |
|---|---|
| A restored shard leaves everything | **proven needed**: without it, two servers in 102 of 560 histories |
| A half-received copy stays out | **proven needed**: without it, a range served with rows missing, 14 of 560 |
| A range that had begun to be cleaned stays out | **proven needed**: the same, 2 of 560 |
| "Not confirmed", and the version record | **proven needed** |
| The record holds what was just committed | **proven needed** |
| `repair` sets aside before it confirms | **proven needed** |
| The restore's wait | **proven needed** |
| The callee's incarnation in a call | not needed: **taken out** |
| The second question to the map, before a held range is released | **kept without proof** for now: its run has not ended |

## 7. Moving an existing map over

- **No migration step.** The new value is a table of its own, created at the first event. The
  wire keeps its prefix. A shard that was never restored stores its value and goes on.
- **The keeper must run the new SDK to answer the question of section 2.** Keeper and shards
  are one class, so one deploy brings all of them; a keeper that still runs the old code
  answers `404`. A range that is closed for a change then stays closed until the keeper
  runs the new code. To keep that window shut, a source asks the question once *before* it
  fences, and does not fence without an answer *(not run)*.
- **Until every shard runs the new SDK, a restore is not covered.** The procedure of ADR 0049
  (hold, wait, restore, `check`, `repair`) stays the documented one, and stays correct
  after it.
- **A whole app restored from a backup** renews every scope, so every member leaves and the
  keeper is not confirmed: the map serves nothing until it is repaired. The backup guide
  already asks for a hold and a repair there. It must say that they are now required.

### What each SDK needs

| SDK | Runs shards | Needs |
|---|---|---|
| Rust | yes | all of it |
| TypeScript | yes | all of it, against shared vectors: the table of section 3 (state before, state after), the question and its answer, the keeper's refusals, the new plan |
| Go, Python, C, Zig | no: `check` and `repair` where the SDK has them | read `unconfirmed` and `older`; the plan's new first part; the new order. From shared vectors |

An SDK that does not know `unconfirmed` reads the keeper's status as before. Its `repair`
raises the counters, which confirms the keeper, **without setting anything aside first**.
So the keeper takes the confirmation only from a call that says it did *(not run)*; an
older `repair` then ends unclean, and says to use a newer SDK.

## 8. The price

Histories, of 1,200, in which the shard that the map names serves the range at the end with
no operator. "Today" is the unreleased set of rules that this replaces, on the same
generator; its samples are small (150 to 500), so read it as rough. The last column is of
14,400 histories each.

| Put back, with no hold | Today | This record |
|---|---|---|
| The source of a change, once | about 1,102 | 1,098 |
| The target, once | about 1,075 | 989 |
| Both, up to twice each | about 880 | 789 |
| The keeper or the directory, once | about 1,104 | 1,023 |
| The source, and the keeper or the directory | about 1,096 | 812 |

- **The target:** its half-received copy goes aside, and blocks the next one until an operator
  clears it (`check` says `blocked`, and the advice names the call).
- **The keeper or the directory:** by design ([section 4](#4-a-keeper-or-a-directory-that-was-put-back)).
- **Requests:** one question to the keeper per change more than today, and one per restored
  range. None per client request.
- **Storage:** one small row per member.
- **Time:** some 30 s per `actor restore`.

### Tried, and left out: dropping the half-received copy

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

## 9. What this does not promise

- **Rows are kept, not merged.** Writes that went to a history a restore took back are in
  that history, or aside. An operator compares.
- **A shard restored to an old moment serves old rows** if the map still names it. That is
  what a restore is for.
- **One batch of a source's cleaning** can fall between its target's `200` and a restore of
  that target. Those rows are in the target's history.
- **A client's request, or something sent out of the platform,** can arrive after the wait
  (1.2).
- **A restore by a node of 0.17** of a shard that has stored nothing yet is not seen (1.1).
- **It is not proven.** It was searched, hard, in a model of the Rust SDK. The model has no
  key that expires during a restore, no policy, and no shard of an older SDK beside a new
  one. The host's part is assumed there to do what section 1 says.

## What was run

In the Rust shard model: the real handlers of the shards, the keeper and the directory,
over simulated storage, calls and time. Calls are lost, late, repeated; actors die between
and inside events.

| Run | Size | Result |
|---|---|---|
| Random histories: 14 kinds of restore, of the shards, the keeper and the directory, alone and together, up to three times | 201,600 | no row lost, never two servers, nothing served with rows missing |
| The same, with the target's half-received copy dropped | 201,600 | the same, but for one history where the check asked too much; that part is **running again** |
| Every combination of the steps that each actor was ever at, in a split followed by another, and in a split merged back; with no hold first, and held at once | 37,696 | the same |
| Every call ever sent to an actor, once more, just after its restore | 19,494 | the same |
| A repair cut off after two of its steps, the hold lifted, writes to every shard that takes them, a second repair (an earlier build) | 3,428 | no acknowledged write gone |

The combinations and the late calls were made on the last build with the
half-received copy dropped. Without that, the combinations ran in full on an earlier build,
which did not yet look for rows missing.

On the rules that this replaces, the combinations find a shard serving what the map
gives another in 671 of 5,295 combinations.

**The searches are checked by taking parts out.** A clean run says nothing if it could not
have failed, and twice it could not: "never two" was first not asserted between a restore
and a repair, and "served with rows missing" was not seen at all. Both are asserted at
every event now. What a shard has to hold is worked out from what the servers held at the
moment that its rows are from, not from any flag of the protocol.

## Alternatives

- **More rules about what other actors answer.** What we did. Each closes one schedule.
- **The shard holds itself after a restore**, and an operator lifts it. Simple and safe, and
  measured: 463 of 1,200 histories served again with no operator, against 1,190.
- **A refusal of any restore that is not held.** The host does not know what a map is. As a
  warning in the command it is worth having.
- **A barrier in the host over every actor of a map**, which pins the state before the
  restore. It would close what section 9 leaves. It is a protocol of its own, for one batch
  that `check` reports.

## Order of work

1. The host's part (section 1), released on its own: built in 0.19.
2. The rule of section 2, in the Rust SDK. It needs no host change.
3. Sections 3 to 5 in the Rust SDK, with the model, then shared vectors.
4. TypeScript, then the other SDKs' `check` and `repair`.
5. The rules of section 6, one at a time, each with its run.
6. The guides.
