# Node leases and ownership records

This page says how WasmKeep makes sure that one node at a time runs an actor.
It is for operators who want to know what a node waits for, and for
contributors who change the code. Why it is built this way, and what was
rejected, is in [ADR 0020](../adr/0020-one-lease-per-node.md).

In short:

- Each node holds one **lease**, an object in the bucket that it rewrites every
  2 seconds. It covers every actor of the node.
- Each actor has one **ownership record**. It names the node that runs the
  actor. It is written only when the actor changes hands.
- A node acts as the owner of an actor only while its own lease is valid.
- Another node takes the actor only when the lease of the node named in the
  record proves that this node has stopped.

The code is in `crates/wasmkeep-cluster/src/node_lease.rs`, `holds.rs` and
`lease_removal.rs`, and in `crates/wasmkeep-server/src/cluster/`. The
simulations in `sim/` run the same code.

Related pages: [operating a cluster](../operate/cluster-operations.md),
[when a node dies](../operate/failover-and-scaling.md), and
[the bucket's guarantees](../deploy/buckets.md).

## Words and times

| Word | Meaning |
| --- | --- |
| Instance | 64 random bits, drawn at each start of a process. Without a source of randomness a node does not start. |
| `written_at` | When the lease was last written `live`, by the clock of the node that wrote it |
| Hold | What a node has after it acquired an actor. It ends with a release. |
| Generation | A number in the record. Every acquisition adds one, so each hold has a number of its own. |
| Free | Said of a record that another node may take |
| Lapse | A node's own lease ran out |

| Time | Default | What it is for |
| --- | --- | --- |
| ttl | 10 s | How long a lease lasts |
| grace | 5 s | How much longer another node waits |
| safety | 2 s | How much earlier the owner stops |
| skew | 1 s | How far a clock may be from true time, at most |
| heartbeat period | 3 s | How often a node reads its peers |
| horizon | 10 s | How long a peer is trusted after its last write: three periods plus the skew |

Safety must be shorter than the ttl, and grace plus safety at least twice the
skew. A heartbeat period longer than a third of the ttl is refused at start.
The numbers below are for these defaults.

## The rule that everything serves

Say a node wrote its lease last at time `t`, by its own clock.

- The node itself acts as owner until `t + ttl - safety`: 8 s.
- Another node may take its actors after `t + ttl + grace`: 15 s, by its own
  clock.

Both clocks are within the skew, so the first moment always comes before the
second.

**The node's own 8 s run on two clocks,** and are over as soon as one of them says so: the
wall clock, and a steady one that nobody sets and that goes on while the machine
sleeps. If somebody sets the wall clock back while the bucket is away, the node gets no
more time by it. The steady clock counts from just before the write was sent. On Linux it
is `CLOCK_BOOTTIME`, on macOS `CLOCK_MONOTONIC`. On other systems it is a clock that stands
still while the machine sleeps, and then the wall clock alone tells of the sleep.

`t` is read before the write is sent, never when its answer comes. The other nodes
count from the date in the object. A node that counted from the answer would go on
longer than they expect, by as long as the write took.

Every write of a lease or of a record is conditional: it succeeds only
if the object is still the one that the writer read. A write that arrives late
fails, and extends nothing. The bucket must enforce conditional writes. Each
node tests this at start.

## The bytes

### The node lease

The object `nodes/<id>`, for example:

```text
wasmkeep-node 3
live 5f0c1d2e3a4b5c6d
1767000000000
node-a
http://10.0.0.1:8080
0.29.0
default/default
https://10.0.0.1:8443
<pins>
serving
secrets
<words>
load actors=3 sockets=0 events_per_min=12 front_per_min=-
```

The first three lines are the lease. The protocol judges by these alone.

| Line | Content |
| --- | --- |
| 1 | The format |
| 2 | The state, then the instance (`-` for none) |
| 3 | `written_at`, in milliseconds since 1970 |
| 4 to 7 | Node id, address, version, app |
| 8, 9 | Cluster address and certificate pins; empty without TLS between nodes |
| 10 | `serving`, `draining`, `drained` or `stuck` |
| 11 | `secrets`, or empty |
| 12 | Words that say what the node can do. A reader skips those it does not know. |
| 13 on | The load, then what the node says of an encrypted app. Each may be missing. |

The state is one of:

- **`live`**: the node holds the lease.
- **`released`**: the node stopped cleanly.
- **`fenced`**: another node, or an operator, took the lease.

A `released` or `fenced` lease keeps the `written_at` of the last `live` write.
Whatever its age, it is not live. A fence that an operator creates where no
object was has only the first three lines, and names no instance.

A `released` lease may carry the word `complete=<instance>` on line 12. It says
that nothing which this process sent can still reach the bucket. See
[A complete stop](#a-complete-stop).

An object in any other format is unreadable. It frees nothing.

### The ownership record

The object `state/<tenant>/<app>/owners/<class>/<name>`:

```text
wasmkeep-owner 1
node-a 5f0c1d2e3a4b5c6d
7
```

Line 2 names the node and its instance, or `- -` for nobody. Line 3 is the
generation. A released record keeps its generation. Versions 2 and 3 of the
record add lines for [the recorded head](hand-over.md)
and [the witness](witnesses.md).
The rules on this page are the same for all three.

The key of an ended actor may hold a removal's mark instead of a record
([ADR 0054](../adr/0054-ownership-records-that-are-removed.md)).

### The mark of a lease's removal

```text
wasmkeep-node-forgotten 1
1767000000000
```

It stands at `nodes/<id>` between the two requests that remove a lease. The
number is when it was written. It is not a lease, and it frees nothing. No node
writes over it. See [Removing old leases](#removing-old-leases).

### The upgrade floor

`formats/<tenant>/<app>/floor` names the oldest minor version that may serve the
app:

```text
wasmkeep-floor 1
0.29
```

An app with encrypted state has one more line, `state-sealed`, with a counter unless an older release wrote it
([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)). Any other body
stops the start. When the floor is written is in
[ADR 0043](../adr/0043-rolling-upgrades.md).

No command removes the floor: not `app delete`, not `deploy --recreate`, not a
restore. It only rises, by conditional writes. A node that already serves when
the floor rises above its version goes on until it stops. A starting node cannot
notice every rise by itself. So `wasmkeep cluster upgrade finalize` lists the live
nodes again 25 s after it raised the floor, and names those that are too old.

## Starting a node

The steps, in this order:

1. **Lock the data directory** for this app, before a local file is read. The
   kernel frees the lock when the process is gone. If another process has it, the
   start waits 5 s, then stops with a message that names the directory. The lock
   keeps two processes off one disk. It never proves who owns an actor.
2. **Test the bucket's conditional writes** on an object under `probe/`.
3. **Read the upgrade floor.** A floor above this version stops the start, and so
   does an unreadable one. So does an unsupported or missing floor, in an app that has
   actors in the bucket or another registered node. Then read the app's generation floor
   ([ADR 0045](../adr/0045-the-generation-floor-of-a-restored-app.md)).
4. **Check the versions of the other nodes**
   ([ADR 0043](../adr/0043-rolling-upgrades.md)). Over an upgrade floor more than one
   minor version below, every node of another version must have released its lease, or be fenced for
   ttl plus grace. Over a higher one that goes for a node older than the version before this one. Beside it, **check that nobody else uses this node id** (below).
5. **Write the lease `live`** for the first time.
6. **Read the upgrade floor again.** It may have been raised while no other node
   could see this one. A refusal here releases the lease. Without an answer, the
   node goes on renewing its lease and asks again after each renewal. It takes no
   actor meanwhile. A node that began over a floor more than one minor version below lists the nodes,
   raises the floor to the version before its own, reads it, and lists again. If either listing shows an older node
   that is live, or stale without a release or a fence of ttl plus grace, this node releases its lease and stops. In the first one that
   goes for a node of any other version.
7. **Take actors.**

A failed read is tried again. It never counts as a good answer.

### The check of the node id

The node reads `nodes/<id>` every half period, and again at the end of its wait.
The wait counts from the answer to the first read, not from the question: a
question may hang, and then find a lease that was renewed just now. The first
read may be made early, while the components are downloaded and compiled.

| What the first read finds | How long the node waits |
| --- | --- |
| Nothing | ttl plus grace: a process whose lease was deleted has time to show itself |
| A `live` lease | ttl plus grace |
| A `released` or `fenced` lease | Until its `written_at` is ttl plus grace old |
| A `released` lease with `complete=` | Until its `written_at` is twice the skew old (2 s), so mostly not at all. Only if this process has the lock of the data directory; else as the line above. |
| A fence that names no instance | ttl plus grace, and at least until the fence's date plus twice the skew |
| The mark of a removal | Until the mark is gone, 60 s at most. Then the check begins again over no object, and waits 45 s: the bucket client's request time, plus ttl plus grace. |
| Something unreadable | ttl plus grace, and the horizon at least |

Over a fence that names no instance, the first write is so never dated earlier
than that date plus twice the skew. Readers can then tell which of the two is
newer.

What may happen during the wait:

- **The process that was first read ends**: `released` or `fenced`, with the same
  instance. It may have renewed its lease in between, unseen. So this end gets a
  wait of its own, by the same table, for ttl plus grace at most.
- **An ended lease disappears.** The live nodes, or an operator, removed it. The
  check begins again, with the longer wait of 45 s.
- **An operator's fence appears where nothing was.** It is not another process.
  The wait goes on, for ttl plus grace more at most, and at least until the fence's
  date plus twice the skew.
- **A fence that names this very process** stops the start. An instance never
  writes `live` again after its own end.
- **Any other change** is another writer. The start stops and says which. If the
  lease was written `live`, it says both that it can be: a process that runs, or the
  last write of one that was killed, landing late. One read cannot tell them apart.
  The next start waits its whole time again and passes if it was the late write.

A date becomes a wait once. The wall clock is read before the clock that nobody
sets, so a process that stands still between the two waits longer, not less.

### The first write

It is conditional on what the check read last. If there was nothing, it creates
the object.

- **No answer:** it is tried again.
- **Its condition fails on the first try:** somebody wrote in between. The check
  begins again.
- **Its condition fails after a try without an answer:** the start stops. The
  unanswered write may have landed, and been fenced since. The next process has
  an instance of its own and starts normally.

### After a crash

The lease is still `live`, so the next process waits the whole 15 s from its
first read. Counting from the lease's own date would let one wrong clock decide
that a running process is gone.

## Renewing the lease

The lease is written on a task of its own. It waits for no listing and for no
secret.

- The next write is due 2 s after the `written_at` of the last acknowledged one:
  a quarter of `ttl - safety`, and a heartbeat period at most.
- A write may take 2 s, also a quarter. When less than two attempts are left
  before the lease runs out, the write may take all the time that is left.
- After a timeout the next write goes at once. After a quick error it goes 0.5 s
  after the send.

So after one write that times out, another one still has its whole time, and ends
2 s before the lease runs out.

**A failed condition is not proof of a loss.** An earlier write may have landed
with its answer lost. The node reads the object once:

- It is `live`, names this instance, and is newer than what the node holds: it is
  the node's own write. The node takes its version and its date.
- It is the node's own, but not newer: the bucket refused the write without cause,
  the read was behind, or the node's clock went back. The lease lasts no longer.
  The next write is conditional on what was read, and settles it: it lands, or
  finds the node's own later write, or a fence. If the read showed the very version
  the write named, it counts as failed only when the write before it failed too.
- Anything else: the lease is lost.

**A lost lease.** The node ends every hold without releasing any. It sends no
release from then on, not even one that was waiting. `wasmkeep serve` exits with
an error, and a supervisor starts it again. A process that serves several apps
restarts only this app's part.

**A lease that only ran out.** The bucket did not answer for 8 s, and the node
saw no other writer. It closes its WebSockets, ends every hold, keeps the
releases for later, and reports that it is not ready. It goes on trying to write
its lease, on the same condition. When a write succeeds, nobody changed the
object meanwhile, so nobody freed the actors. The node acquires them again, at
new generations. A short outage of the bucket so restarts no node.

**A release just after the lease ran out.** The node notices a lapse when a lease
write ends. That may be up to 2.5 s after the lease ran out: a write that fails
quickly just before, the next one 0.5 s after it, and that one hangs for its 2 s.
An actor that is used in that time gives up its hold and sends its release at once:
8 to 10.5 s after the date of the last acknowledged lease write. Once the release
lands, another node takes the actor without a fence. This is safe: the node stopped
acting before it sent the release, and the other node reads the record after it
landed.

**Two processes with one node id.** The second one's write fails its condition,
and it stops. The rounds also read this node's own lease, and stop it if they
show another writer:

- A body with another instance is another process.
- A body of the process that this one replaced, dated no later than the body
  replaced, is only an old copy. It is ignored. So is a body of an earlier
  runtime of this same process.
- A runtime whose own lease task has ended judges nothing any more. What it sees
  is its successor.

## Fencing a node

### By a peer

A node fences another one only if all of this holds:

1. Its own lease is valid, with room for one whole attempt (2.67 s).
2. It has seen the other's lease unchanged for 6 s, by its steady clock: a third of the
   ttl plus one attempt. Only bodies that were just read count, not those kept from before.
   After a lapse of its own the 6 s begin again, so after an outage every node
   renews first and judges later.
3. The other's `written_at` is more than ttl plus grace old.
4. One new read shows the same instance and the same date.

Why rule 1: the fence is one read and one write, and both together end within one
attempt. So the whole fence is sent while the node's own lease is valid. A node that
cannot renew its own lease judges nobody.

Why rule 2: a date alone rests on two clocks. Six seconds are three times the 2 s
between two renewals. A node that still renews shows a new date in that time,
whatever its clock says.

The fence is conditional on that last read. If the object changed in between, the
write is refused, and the node reads the object once more:

- It shows the end, `fenced` or `released`, of the very lease that was watched, or
  nothing: another node's fence landed first, or the bucket's client sent this write
  twice. The requests kept here for that node's actors ask again at once.
- Anything else: the other node wrote, so it is alive, and its watch begins again.

Both reads and the write end within the one attempt of rule 1.

A fence that gets no answer, or that is not sent for lack of room in this node's own
lease, leaves the watch as it is: the next round that reads the lease unchanged tries
again. Only a lapse of this node's own lease, or a new write of the other, starts the 6 s
over.

A node fences 8 others at once at most, on a task of its own.

**When.** At the moment rules 2 and 3 begin to hold, by this node's clock, not at its
next round of reads, which is up to 3 s later. The read of rule 4 is the only one that
costs: one for each death and each surviving node. Of several apps in one process, one
fences it, and the others then need no read. Only its own fence tells a process that a
lease ended: a read that shows another end may be an old one, and it looks again. It
relies on its own fence for 30 s, as long as a write of the dead process may be under way:
if somebody removed the fence, such a write can land over the absence. The survivors do
not all ask at once. Each waits a little for each dead node: 50 ms for every node watched at most, never more than a second, drawn from the two names. When a
hundred leases end in one second, each survivor reads each of the hundred once, spread
over about that second. A bucket that was away for all nodes ends no lease of another
this way, since after a lapse of its own rule 2 begins again.

A fence covers all actors of that process. The fenced node finds out at its next
write, and stops.

### By an operator

`wasmkeep cluster fence <node>` writes the same fence without watching first.
The date that it keeps makes this safe: the actors are free ttl plus grace after
the node's last write.

If there is no object, the command creates a fence with no instance:

- The create is given up after 10 s, by the wall clock or by the monotonic one,
  whichever passes first. The command then fails and asks to be run again.
- The fence is dated 40 s ahead of the operator's clock: those 10 s, and the 30 s
  that a request given up may still take to land. So it lands before its own date.
  The actors are free 55 s after the command.
- Its date is moved to the bucket's time (plus one second and the skew) if that is
  later. It is never moved back: a node that read the later date could be served
  it again.

The command warns if the operator's clock is behind the bucket's by more than the
skew, or ahead of it. It writes nothing over a lease that has ended, an
unreadable object, or the mark of a removal.

## When a record is free

A record that names nobody is free. One that names a process is judged by a read
of that node's lease, made after the read of the record. The order matters. A lease
that was read first may still show the process before. If the record then names the
process that replaced it, the old lease would free a record that is held.

| The lease says | The record is |
| --- | --- |
| `live`, the same instance | held |
| `live`, another instance | free at once |
| `released` or `fenced`, any instance | free once its `written_at` is more than ttl plus grace old |
| nothing, something unreadable, or a removal's mark | held |

A missing lease frees nothing. **So never delete an object under `nodes/` by
hand.** To free the actors of a node whose lease is gone, run
`wasmkeep cluster fence`, or start a node with that id.

The read must not be older than what this process has read of that lease before.
See [Old answers from the bucket](#old-answers-from-the-bucket).

## Taking an actor

A node takes an actor when a request, a call or an alarm for it arrives. A
failover takes no actor before somebody asks for it.

1. Take the actor's lock on this node.
2. Read the record.
3. If it names another process, read that node's lease and judge as above.
4. Ask once more whether this node's own lease is valid, without a lapse since
   step 1.
5. Write the record, conditional on the read of step 2, with this node, this
   instance and the generation plus one. Without a record, create one. Its
   generation is above every generation in the actor's history, and above the
   app's generation floor.
6. Restore the actor, then run it.

A node also acquires a record that names its own process, for example when a
release did not land. That too adds one to the generation.

**No answer to the write.** It may still land. The node reads the record back:

| The record read back | What it means |
| --- | --- |
| Exactly what was written | The node has the actor |
| Another process that is not free | The race is lost; the request goes there |
| This process, at a generation it already held | The first read was an old one. Nothing is taken; the caller tries again. |
| Anything else | Not known yet |

Not known: the request is answered `503`, and a background task goes on reading
the record.

- The write landed, and the record is nobody's here: the task releases it.
- The record changed in another way: nothing is left to do.
- The actor has a hold here: the task leaves the record alone. So it does for a hold
  at that same generation that waits for an actor asleep with open WebSockets, and for
  one that ended but whose release has not landed.
- The record is unchanged: the write may still land. The task waits for it for
  30 s, as long as a request given up may take. The first answered read after that ends it. While
  the bucket gives no answer, it stays.

Why the third case: a second acquisition can write the very same bytes as the first,
so the record may be that hold's. The task's release would carry
[the head](hand-over.md) that the first write recorded, not the one with which the
hold ended.

**The lock.** There is one lock for each actor on each node. It covers an
acquisition, from its read to its end, and the background task above. Without
it, the task could release an actor that a second request has just taken.

## Giving an actor up

An actor is released when it goes to sleep, when it moves or is drained, when the
node stops, and when one of its uploads fails. An actor that sleeps with open
WebSockets keeps its record ([ADR 0024](../adr/0024-socket-home.md)).

1. The node stops acting as owner. This comes first, whatever the bucket says.
2. It writes the record with nobody in it and the same generation. The write is
   conditional on the version that the hold wrote.

If this fails for 1 s, the release waits in the background. Each try is the same
write on the same version, so it can never undo a later hold. It ends when it
lands, or when a read shows that the record is no longer this hold's. The tries
pause while the node's lease is not valid. After 32 refusals in a row a pass
stops, so a bucket in trouble gets no burst of writes.

A hold that is dropped, for example after a failed upload, keeps the actor's lock
for up to 1 s while its release is sent. The actor's next request on this node
waits for that. Without the wait it would often read the record just before the
release lands, and answer `503`.

## Old answers from the bucket

WasmKeep needs a bucket whose reads show the latest write. These rules limit the
harm if a replica or a cache answers with an older body all the same. They do not
make such a bucket supported.

Each process keeps the newest lease that it has read of every node, for as long
as it runs. Every read counts: the rounds, the listings, and the reads that judge
a record.

**Which of two bodies is newer:**

| Two bodies | Order |
| --- | --- |
| One instance, different dates | The later date is newer |
| One instance, one date | `released` or `fenced` is newer than `live` |
| Two instances | The later date is newer. The same date: no order. |
| Two fences that name nobody | The later date is newer |
| A fence that names nobody, and a body that names an instance | The body is newer only if it is dated at least twice the skew after the fence |

**A read made to judge a record** that returns an older body is made again, three
reads in all. If all are older, nothing is judged and nothing is written. The
request is answered `503`.

**An instance that was replaced never comes back.** It counts as replaced once a
body of another instance has taken its place, and that instance was then read
writing `live` again: with a later date than both, and a date that is current. From
then on every body of the old instance is old, whatever its date. The same holds for
a fence without an instance, up to its date.

Current means: dated no more than twice the skew ahead of this node's clock, and no
more than ttl plus grace behind it. Without the second bound, two old bodies of a dead
process, served in order by a replica that lags, would mark the running instance as
replaced for good.

**The newest body is not kept for ever.** A clock that ran ahead could otherwise
block a node's actors. The body held is given up when all of this is true:

- the reads that judge records returned only older bodies for ttl plus grace;
- no two of these reads are more than one ttl apart;
- no read returned the body held, or one that is not older, and none found the
  lease missing.

Its place is taken by the newest of the older bodies that any read returned
meanwhile, not by the one read last. Two kinds are passed over: bodies of a
replaced instance, and bodies that name an instance and are dated more than twice the
skew ahead of this node's clock. (An operator's fence names nobody and is dated ahead
on purpose, so it may be taken.) If none can be taken, the body just read takes the
place. The time is measured on a clock that nobody sets.

A body of a replaced instance, or one held back as dated ahead, neither starts nor
extends this time. Otherwise a replica could serve a replaced body for the whole time,
and then an earlier end of the running instance. That end would be believed at its
first read, and free the records of a running process.

After such a change two more rules hold. A fence that names nobody counts as old
if it is dated before the body held. And a body of the instance that was given up
does not come back while it is dated more than twice the skew ahead of this clock.

A lease that is gone stays in the table, so its older bodies stay old.

## Watching the other nodes

A node reads the leases of its peers to know where to send requests, whom to
trust and whom to fence. This decides nothing about ownership.

- **A round every 3 s** reads each node that may still write, one request each,
  32 at a time, 2.67 s each at most. Each answer counts as soon as it is there. A
  read that fails changes nothing about its node.
- **A listing of `nodes/` every 30 s** finds new nodes and those that are gone. It
  has a task of its own, so a slow listing holds up no round. It is also made when
  asked for, once a period at most: by a hello, by an unknown certificate, or by a
  record that names an unknown node. A listing that fails is tried again after
  one period, then two, then four, up to 30 s.
- **Stopped nodes** (`released`, `fenced`) are read by the listings only.
- **A new node says hello** to the live nodes of its app. They read its lease at
  once. A node named in a signed call, or in an unknown certificate, is read
  too: once a period for each node, and four certificate names a period.

**A peer is trusted** until its `written_at` plus the horizon. Only a later
`written_at` extends this. A lease dated ahead of this node's clock counts from
when the process first read it. If the trust would end before the next round's
answer, the node reads that peer early.

**Order.** The answer to the read that was sent last wins. A `live` body never
replaces a `released` or `fenced` one of the same instance.

**A node that is gone** leaves the list of trusted senders at once. The process
forgets it after 60 s, when no earlier read can still arrive.

### Several apps in one process

Each app has its own node id, lease and holds. The process has:

- **One reader.** It reads each node once a round for all its apps. Its period is
  the shortest of theirs. Every answer goes to every app at once, and each app
  judges for itself. An app's first round is its own.
- **One table** of the newest leases.
- **One early read** of a peer for all apps.

If the reader makes no progress for a period and a quarter, each app reads for
itself until the rounds go on.

## Finding the owner

To route a request, a node reads the actor's record once, for 2.67 s at most. If
the record names another node that is live, the request goes there. Otherwise the
node tries to take the actor, or places it on another node
([ADR 0041](../adr/0041-placement-at-wake-up.md)). Routing reads no lease.

At most 512 waits in the process, and 64 for one actor, may last longer than
250 ms for this read. Over that, the wait ends at 250 ms.

The owner's name is remembered for 1 s:

- counted from when the read began, not from its answer;
- or from when a request was sent to the owner, if the actor ran there; but for
  10 s after the last read of the record at most. This holds for requests and
  calls, not for WebSocket upgrades or alarms, and not for a node that is
  suspected.

A node that is not the owner any more does not run the request. It answers `503`
and names the owner that it read in `x-wasmkeep-owner-seen`. A call, or a request
without a body, is then sent once more, after a new read of the record.

## Stopping a node

1. End the actors, and release each one.
2. Wait for the releases that are under way, and for the last deletes.
3. Close the database pools that have a limit for the whole cluster. If one does
   not close in 5 s, the lease stays `live`, so that the other nodes go on
   counting its connections. A peer then fences the node.
4. Refuse every new write from here on, except of this node's own lease.
5. Make the lease invalid on this node. A lease write that is under way is not
   cut.
6. Write the lease `released`. This frees every record whose release did not land.

A failed write of step 6 is tried again. Steps 5 and 6 together take 7.7 s at
most. If they fail, the lease stays `live`: a peer must fence it, and a restart
waits ttl plus grace.

**A stop during the start.** Before the first lease write is sent, nothing is
written. A first write that was sent is seen through. If it gets no answer, one
more try is made, at once. What landed is released.

**A drain** releases each actor in the same way. The node reports `drained` only
when no release and no unknown acquisition is waiting.

### A complete stop

The word `complete=<instance>` in the `released` lease says that a successor need
not wait. The node writes it only if both are true:

1. All that the stop waits for ended in time.
2. No write to the bucket is under way, and none ended without an answer in the
   last 40 s. The bucket client itself counts them, its own retries too. It first
   refuses new writes, and only then is asked. One kind is left out, below.

**A clean-up of an actor's history does not count.** Its DELETEs may still be under way,
or have had no answer. They take only objects below a snapshot. Every later owner starts
from that snapshot or a newer one, and writes under a higher generation. So nobody needs
such an object again, and nobody writes one of its name. Another node can take the actor
right after any stop, complete or not, so this is no new case. A restore of the whole app
does write such names again. It does not read this word, and waits for late requests by
itself. Any other write counts, the other DELETEs too.

Otherwise the lease is `released` without the word, and a restart waits until the
lease is 15 s old. The word counts only in a `released` lease, and only for the
instance on line 2.

## Removing old leases

A node that starts again under its id reuses its lease. A cluster that gives each
start a new id leaves old ones behind. The live nodes remove them.

- **Who:** in each app, the live node with the lowest id that takes actors and is
  not suspected. If two nodes think they are the one, the conditional write
  decides.
- **When:** every 15 s it lists the keys of `nodes/`. It reads those that changed
  since and are at least 16 s old, 64 at most.
- **Which:** a `released` or `fenced` lease of its app, more than 24 hours old. A
  `live` lease that was not written for 24 hours, by its own date and by the
  bucket's, is fenced first. An operator's fence without an instance names no app
  and stays.
- **Only if no ownership record names the node,** as owner or as
  [witness](witnesses.md), in
  any app of the prefix: the lease is what frees such a record. An unreadable
  record may name any node, and keeps every lease. So does a tombstone that the move
  of the layout left among the records.

The removal has two steps, since a bucket's DELETE takes no condition:

1. Replace the lease by the mark. The write is conditional on the version that
   was read before the records. If a node started meanwhile, it fails.
2. Delete the mark. No delete is sent more than 10 s after the removal began.

**Why this may delete a lease, and a person may not.** The danger of a delete by hand
is a request of the old process that lands afterwards. A request that was given up can
land for 30 s. After 24 hours nothing of that process can land any more. A lease that
is still `live` is fenced first: a process that stood still for a day then fails its
next lease write, and stops.

A mark older than 16 s was left by a removal that did not finish. The remover
reads it again and deletes it.

The records are read in pages over several rounds. What a record named is
remembered by its `ETag`. A lease that a record still names is looked at again
after 10 minutes, by that one record. A round removes 16 leases at most. After a
failed request the next removals wait 15, then 30, then 60 s.

`--no-lease-removal`, or `lease-removal = false` in
[the node file](../reference/node-file.md), switches this off. Set it the same on
every node.

`wasmkeep cluster forget <node>` does the same by hand for a `released` lease
more than 41 s old. Until then a request of the old process may still land, and a
restore of the whole app waits for that only while it finds the lease. It also
removes an unreadable object. It never removes a `live` or `fenced` lease. For an
unreadable object there is no mark: the command reads the object again, then
deletes it.

## Failure cases

The last column names the test. `sim` means a simulation in `sim/tests/`. Each
simulation also runs with rules left out, and must then find two owners or
another broken promise. This shows that it can see the fault.

### Starting and stopping

| Case | What happens | Test |
| --- | --- | --- |
| The bucket ignores conditional writes | The node does not start | `a_bucket_that_ignores_conditional_writes_is_refused` |
| A second process with a running node's id | It takes nothing and stops | `a_second_node_with_a_live_nodes_id_runs_nothing`, `a_second_process_with_a_live_node_id_takes_no_lease` |
| The last write of a killed process lands during the next one's start check | That start ends and says so; the next one passes | `a_late_write_of_a_killed_process_is_not_called_a_twin_for_sure` |
| Two processes with one id start together | One stops | `a_twin_started_at_the_same_moment_is_found_while_running` |
| No lease under the id: it may have been deleted while its process ran | The start waits ttl plus grace | `a_new_node_id_waits_ttl_plus_grace_too` |
| A restarted node reads the old process's body again | Not another process; the node goes on | `a_predecessors_body_read_after_a_restart_is_not_a_twin`, `only_the_replaced_writers_past_is_not_a_twin` |
| A real twin just after a restart | Found, whatever its body says | `a_twin_is_found_after_a_restart_whatever_its_body` |
| A stopped runtime sees its successor | It judges nothing | `a_stopped_runtime_does_not_judge_its_successor_a_twin` |
| The first write landed, was fenced, and its answer was lost | The start stops; nothing is written over the fence | `a_first_write_fenced_before_its_reply_stops_the_start`, sim `a_start_over_its_own_end_is_caught` |
| The same, replaced by a twin | The start stops | `a_first_write_replaced_before_its_reply_stops_the_start` |
| The first read hangs, and finds a lease just renewed | The wait counts from the answer | `a_first_read_that_hangs_shortens_no_wait`, `a_first_read_that_hangs_takes_no_running_nodes_lease` |
| The old process renews and stops between two reads | Its end has a wait of its own | `an_end_that_came_after_the_first_read_has_a_wait_of_its_own` |
| Somebody sets a node's clock back while the bucket is away | It stops acting after its 8 s all the same | `a_clock_set_back_gives_a_node_no_more_time`, sim `a_clock_set_back_gives_no_second_owner` |
| Somebody sets a node's clock forward | It fences nobody sooner by it | `a_wall_clock_that_is_set_ends_no_watch` |
| The process stands still between reading two clocks | It waits longer, not less | `a_pause_between_the_two_clocks_shortens_no_wait` |
| A fence without an instance is found, or appears late in the check | The first write is dated after it by twice the skew | `a_start_over_a_created_fence_dates_its_body_after_it` |
| The floor is above this version, or is raised during the start | The node does not start, or releases its lease | `a_floor_above_this_version_stops_the_start` |
| The second read of the floor gets no answer | The node renews its lease and asks again | `the_floor_read_after_the_first_write_waits_for_an_answer` |
| A removal is under way at the start | The node waits until the key is gone | `a_node_starting_while_its_lease_is_forgotten_waits_for_the_delete`, `a_mark_that_only_the_first_read_saw_makes_the_wait_longer` |
| Its mark is never deleted | The start gives up after 60 s | `a_forgotten_mark_never_removed_stops_the_start` |
| A stop while the first write is under way | What landed is released | `a_stop_while_the_first_lease_write_answers_releases_it`, `a_stop_after_the_first_lease_write_timed_out_releases_it` |
| A stop with a hung or refused last write | Tried again within the limit | `a_clean_stop_during_a_hung_lease_write_still_releases`, `a_clean_stop_retries_a_failed_released_write` |
| A restart after a complete stop | No wait | `a_node_started_again_after_a_complete_stop_does_not_wait`, sim `nothing_of_a_stopped_process_lands_after_its_successor_began` |
| A stop with a clean-up under way whose DELETE never gets an answer | The word, and no wait for the clean-up | `a_stop_does_not_wait_for_a_clean_up_and_is_complete_without_it`, `only_a_delete_said_to_be_harmless_is_not_remembered` |
| A stop with an upload under way | No word, so the restart waits | `a_stop_with_an_upload_under_way_does_not_say_it_was_complete`, `a_hidden_attempt_without_an_answer_costs_the_word` |
| A file system without locks | The restart waits, whatever the lease says | `without_a_lock_on_its_directory_a_node_waits_as_before` |

### Leases and fences

| Case | What happens | Test |
| --- | --- | --- |
| A lease write times out, and the next one is slow | The lease is kept | `a_timeout_then_a_slow_retry_keeps_the_lease`, `a_slow_first_write_then_a_timeout_keeps_the_lease` |
| A write landed, its answer was lost | The node takes it as its own | `a_timeout_then_a_conflict_that_adopts_keeps_the_lease`, `a_renewal_without_its_answer_counts_from_its_own_date` |
| A write is refused, and the node's own lease is read, no newer than before | The lease lasts no longer; the next write settles it | `a_refused_renewal_never_extends_the_lease_on_a_guess`, `an_adopted_write_that_is_not_newer_is_a_failure` |
| The bucket is away for more than 8 s | Every hold ends; no node restarts | `a_lapsed_lease_ends_every_hold_for_good`, `an_event_stops_when_the_lease_runs_out` |
| The bucket comes back | Every node renews before it judges another | `after_a_bucket_outage_no_node_fences_another_before_renewing` |
| Only the lease's own writes fail | The actors move once the lease ran out | `a_node_whose_lease_writes_fail_hands_its_actor_over_once_its_lease_ran_out`, sim `a_release_after_a_lapse_hands_the_actor_over_safely` |
| A node dies or is cut off | A peer fences it, and its actors move | `a_node_that_stops_renewing_is_fenced_by_a_peer`, sim `one_owner_and_one_generation_per_hold` |
| A slow node that still renews | Never fenced | `nodes_that_renew_are_never_fenced`, `a_node_is_fenced_only_after_a_full_watch_of_an_unchanged_object` |
| The fencing node's own lease lapses | It drops the fence | `a_lapse_after_a_node_was_found_due_cancels_its_fence`, `no_fence_is_started_without_room_left_in_the_lease` |
| A fence request hangs | The reads of the peers go on | `a_hung_fence_does_not_hold_up_the_listing` |
| A fence gets no answer | Tried again at the next round, not a whole watch later | `a_fence_without_an_answer_is_tried_again_at_the_next_reading`, `a_fence_without_an_answer_keeps_the_watch` |
| Two nodes fence a dead one in the same moment | The second finds the first's fence, and its kept requests ask again at once | `the_survivor_whose_fence_comes_second_asks_for_its_kept_requests_at_once`, `a_fence_refused_over_an_end_of_the_same_lease_is_not_called_alive` |
| A node is fenced while it runs | It stops serving and sends no release | `a_fenced_node_stops_serving_its_actors`, `a_release_in_hand_is_not_sent_once_the_lease_was_replaced` |
| The lease object is deleted | It frees nothing | `a_deleted_heartbeat_frees_nothing` |
| An operator fences a node without an object | Its actors are free after the date ahead | `a_fence_over_a_deleted_heartbeat_frees_its_actors` |
| The fence's create lands late | It frees nothing early | `a_created_fence_landing_late_frees_nothing_early`, sim `a_created_fence_dated_when_sent_is_caught` |
| The operator's machine sleeps during the create | The create is given up by the wall clock | `a_create_is_given_up_by_the_wall_clock_after_a_suspend` |
| The operator's clock is behind | A warning; the fence is moved forward if needed, never back | `a_clock_behind_the_bucket_is_reported`, `a_created_fence_is_never_moved_back` |

### Acquiring and releasing

| Case | What happens | Test |
| --- | --- | --- |
| Two nodes want one actor | One write lands; the other node learns the winner | `an_acquire_that_lost_the_race_names_the_winner` |
| The write landed, the answer was lost | The read back shows it | `an_acquire_whose_write_landed_unanswered_holds_it` |
| The write lands later | It is released, if no hold is here | `the_resolver_waits_for_a_write_that_lands_late`, `the_resolver_releases_a_landed_acquire_but_never_a_live_hold` |
| The record read was an old one of this process | Nothing is taken | `the_record_of_an_ended_hold_is_never_a_later_attempts_write` |
| The lease lapses during an acquisition | Nothing is written | `an_acquisition_whose_epoch_moved_writes_nothing` |
| A request right after a cut upload | It waits for the release | `an_acquisition_waits_for_the_release_of_the_hold_just_dropped`, sim `an_acquisition_that_waits_for_its_own_release_is_settled` |
| Thousands of releases after a lapse | 32 at once; a bucket that refuses gets no more | `many_parked_releases_land_quickly`, `a_pass_over_a_refusing_bucket_stops_early` |
| The bucket is slow when an owner is looked up | The request waits, then is forwarded | `a_busy_actor_is_relayed_to_by_a_name_remembered_on_a_slow_bucket` |
| The remembered owner is out of date | It does not run the request, which goes to the new owner | `what_a_former_owner_refuses_goes_to_the_new_one`, `an_owner_that_lets_go_after_every_answer_does_not_keep_the_actor_for_ever` |

### Old answers

| Case | What happens | Test |
| --- | --- | --- |
| An old lease body of a node that started again since | Read again, never judged | `a_stale_read_of_a_predecessor_frees_nothing`, sim `stale_lease_reads_never_free_a_held_record` |
| The same, when a record is read back | The same | `the_read_back_never_judges_a_stale_body` |
| A body from before an operator's fence, dated after it | The fence is newer | `a_created_fence_is_newer_than_the_bodies_before_it` |
| A clock that ran ahead | The body is given up after ttl plus grace | `a_body_dated_ahead_holds_the_newest_for_a_window_only`, sim `a_body_dated_ahead_is_unpinned_and_taken_over_within_a_bound` |
| Old answers before and after a gap | They never add up | `behind_reads_across_a_gap_never_unpin`, sim `an_unpin_across_a_gap_is_caught` |
| Old bodies between answers that the lease is gone | They free nothing | `an_absent_lease_keeps_the_newest_pinned`, `a_lease_gone_for_the_window_is_kept` |
| A replaced instance is served for a long time | It stays old | `a_superseded_instance_is_never_unpinned`, sim `sticky_stale_reads_never_free_a_held_record` |
| An old body dated ahead takes the place of the running instance | The running instance comes back | `a_stale_body_dated_ahead_never_buries_the_running_instance` |
| The oldest body is read last | The newest older one is taken | `an_unpin_goes_onto_the_newest_older_body_read`, sim `a_fence_deleted_before_its_date_unpins_onto_the_newest_older_body` |
| The reader's wall clock jumps | No effect on the wait | `a_wall_clock_jump_never_opens_the_unpin_window` |

### Watching peers

| Case | What happens | Test |
| --- | --- | --- |
| One read hangs | The others count; that peer stays as last read | `hung_reads_past_the_cap_hold_up_neither_the_round_nor_the_answers`, `a_failed_read_carries_a_heartbeat_only_to_its_own_horizon` |
| The bucket is slow for one node | Its trust in live peers holds; a dead one is dropped in time | `forwarding_stays_up_on_a_slow_bucket_while_a_dead_peer_expires` |
| The listing is slow or refused | The rounds go on | `a_slow_listing_holds_up_no_read_and_a_dead_peer_still_expires`, `a_node_restarted_under_its_id_is_read_by_key_whatever_the_listing` |
| A new node | Seen within a period, through its hello | `a_node_that_joins_is_listed_by_its_peers_within_a_period` |
| All its hellos are lost | Found by the listing within 30 s | `a_node_without_hellos_is_found_by_the_scheduled_listing` |
| An older answer arrives late | It undoes nothing | `an_older_read_landing_late_never_undoes_a_newer_one`, `a_live_body_read_late_never_undoes_a_fence_of_its_instance` |
| A dead peer's clock was ahead | Trusted for one horizon from the first read | `a_heartbeat_dated_ahead_is_trusted_one_horizon_from_its_first_read` |
| The process's reader ends | Each app reads for itself | `a_process_whose_rounds_ended_still_reads_each_node_every_period`, sim `the_process_reader_ending_leaves_each_runtime_reading_alone` |
| One app of a process stops | The others go on | sim `one_runtime_stopping_leaves_its_sibling_and_restarts_at_a_newer_generation` |

### Removing leases

| Case | What happens | Test |
| --- | --- | --- |
| A node starts under the id being removed | Its lease is not deleted | sim `released_leases_are_removed_and_no_lease_a_node_wrote_is_deleted` |
| A record still names the node | The lease stays | `a_record_naming_the_node_keeps_its_lease`, `a_record_naming_the_node_as_its_witness_keeps_its_lease` |
| Something unreadable stands among the records | Every lease stays | `a_migration_tombstone_keeps_every_lease` |
| A remover dies after its mark | The next one ends the mark | `a_mark_that_stayed_is_ended_and_a_young_one_is_left` |
| A remover stands still before its delete | It sends nothing past 10 s | `a_held_remover_never_deletes_a_lease_written_after_the_mark` |
| An older node of the app is live | Nothing is removed | `a_live_older_node_blocks_the_removal` |
| A lease stayed `live` for a day without a write | It is fenced first, then removed | `a_live_lease_not_written_for_the_period_is_fenced_then_removed` |

### Which clock bounds what

A time that a node measures for itself, and after which another may act or which must not
be used for longer, runs on the steady clock, or on both:

| Time | Clock |
| --- | --- |
| The lease of this node: every event, acknowledgement, output, DELETE and socket that asks whether it is valid | The earlier of the two |
| The watch before a fence | Steady; the dead node's date by the wall clock |
| Waiting for an unresolved record; how long the app's word on record formats counts | Steady |
| The start of a call that another node sent; the create of an operator's fence | The earlier of the two |
| How long a peer's certificate is trusted: until its heartbeat's horizon, and no longer than that after the heartbeat was first read | The earlier of the two |
| Writes that may still land at a clean stop (40 s); a witness's silence and retries | One that nobody sets. It may stand still in a sleep: then the wait is longer |

These stay on the wall clock, since they hold a date that another machine wrote against
this one's: when an actor of a fenced or released lease is free, whether a node is live,
the age of a signature, the life of a request to delete or restore, the age of objects and
marks, links and webhooks, and alarms. A steady clock cannot read such a date. Hints of
where an actor lives, pauses between tries and moves stay there too: a wrong clock costs a
request or a delay.

### A clock that is off

A clock that is wrong all the time is not helped by the steady one: what a node writes, the
others count from. Two nodes stay safe while their clocks are less than safety plus grace
apart, 7 s at the defaults. No node enforces that. It only tells you, long before:

- **Each node measures its clock** against the dates of the bucket's answers, by the middle
  one of the last 15, and says it in its heartbeat (`clock=<ms>`). An answer that took over a
  second, or that a cache kept, does not count.
- **It compares with the other nodes.** The middle of all of them is taken as right, so the
  bucket's clock may be wrong. Only between two nodes, or two halves, the bucket decides.
- **From 1.5 s on, it warns** in its log: the skew and half a second. The bucket dates its
  answers in whole seconds, so two right clocks can be measured a second apart. One that is
  2.5 s off is always told of, or 3.5 s where each answer takes close to a second.
  `wasmkeep_clock_offset_milliseconds` and `wasmkeep cluster status` show every node's clock, and `unknown` where the bucket gives no
  date or the node runs an older version.

**Nothing goes by it.** The node takes actors, fences and serves as if it had not measured.
Setting the clock is for the machine's time service (`timedatectl`, `chronyc tracking`).

## Known limits

The first group can give an actor two owners. Each case needs a bucket that
serves old bodies, a clock off by more than the skew, or a lease deleted by hand.

- **A first read that is old.** A process that never read a newer body of a lease
  cannot tell. The old body may free a record that is held. This is also so after
  the reader restarts, and for the last body of a removed lease that is served
  again after its node restarted. Simulated: `a_first_stale_read_is_not_closed`.
- **Only old bodies for ttl plus grace,** with no current one in between, are
  believed in the end, unless their instance was replaced.
- **A replica that lags** by about as much as a clock is ahead can make the
  running instance look replaced. Its records are then not protected on that
  reader.
- **A live lease deleted by hand.** A request that the network held can then land
  in the gap, and name another instance. The same goes for a `fenced` lease.
- **A fence without an instance, deleted before its date,** together with old
  bodies. Never delete a fence.
- **A clock that stays set back** by more than the skew once the bucket is there again.
  The steady clock ends the lease that was held meanwhile. The next one carries the wrong
  date, and the others count from it: this is [a clock that is off](#a-clock-that-is-off), as any.
- **A clock that stepped back** by more than ttl plus grace: an old body of the
  node may be dated after its successor's.
- **An operator's clock far behind,** and a create that was given up and lands
  later. Nobody checks that fence. Run `cluster fence` again until it succeeds.

- **A machine that its host stopped** for more than about 7 s, as a virtual machine can be.
  Neither of its clocks went on, so the node believes in its lease until its first answers
  from the bucket.

The second group only makes an actor or a node wait:

- **A delete of a mark that the network holds** past the next node's start deletes
  its new lease. That node stops and is started again.
- **A lease dated ahead by more than the skew.** No peer fences it until that date
  has passed. The other nodes log it, and `cluster status` shows it.
- A node that asks for an actor less often than once a ttl never gives up a body
  dated ahead.
- An instance that a reader gave up, and that really runs on a clock more than twice
  the skew ahead, does not come back on that reader until its clock is right.
- After a clock stepped back, a node's own end may look older than a body read
  before. Its actors are free on that reader only after ttl plus grace of reads.
- An app with no live node removes no lease. Use `cluster forget`.
- A process that stops during its first write may leave a `live` lease, if two
  tries get no answer. A peer fences it.

## What to watch

| Metric | What it says |
| --- | --- |
| `wasmkeep_node_lease_failures_total` | Lease writes that failed. **Alert on this.** |
| `wasmkeep_node_lease_write_milliseconds` | How long this node's lease writes take |
| `wasmkeep_heartbeat_age_milliseconds` | How old the peers' leases are when read. Near 10 s there is no margin left. |
| `wasmkeep_heartbeat_read_failures_total`, `wasmkeep_heartbeat_early_reads_total` | Slow or failing reads of peers |
| `wasmkeep_releases_after_lapse_total` | Actors given up just after a lease ran out |
| `wasmkeep_lease_reads_behind_total`, `wasmkeep_lease_reads_stale_total`, `wasmkeep_lease_reads_unpinned_total` | The bucket served old bodies |
| `wasmkeep_node_lease_removals_total` | Old leases removed, by outcome |

All metrics are in [the reference](../reference/metrics.md).
