# Witnesses: a write held by a second node

A class with `writes = "peer-held"` answers a durable write once a second node has
it on disk. The bucket gets it a moment later. This page says how that works, and
what a takeover does then. Why, and what was measured, is in
[ADR 0046](../adr/0046-a-write-acknowledged-once-another-node-holds-it.md). What an
app may rely on is in [What saved means](../build/what-saved-means.md#peer-held-writes).

It builds on [node leases](leases.md) and on [the recorded head](hand-over.md).

## Words

| Word | Meaning |
| --- | --- |
| Owner | The node that runs the actor |
| Witness | The node that holds a second copy of the writes that the bucket may not have yet. It only keeps bytes. It does not run the actor, and does not open its database. |
| Store | The directory where a witness keeps these bytes. It has an id of its own, drawn when it is created. |
| Tenure | One hold of an actor, with its generation |
| Backlog | What the witness holds and the bucket does not have yet |
| Level | A tenure is "at the level" while it answers writes on the witness's word. Otherwise it is **strict**: it answers when the bucket has the write. |
| Tail | A pointer in the ownership record: "this store may still hold acknowledged writes of that generation" |

## What a loss costs

| What is lost | Acknowledged writes |
| --- | --- |
| The owner | Kept. The next owner takes them from the witness. |
| The witness | Kept. The owner uploads them. Later writes are strict until another witness is named. If its uploads fail too, [it keeps a copy](#when-the-owner-lives-and-the-witness-does-not). |
| The bucket, for a while | Kept. Writes go on until the backlog is full, then they wait. |
| **The owner and the witness, before the upload** | **Lost,** for the writes that the bucket does not have. The actor waits until an operator accepts this. |

A backup or an export taken in that moment does not have these writes yet.

## When a class may use it

`deploy`, a rollback and a whole-app restore refuse a version with such a class
unless, in this order:

1. every live node of the app announces `witness`: it has a cluster listener (TLS),
   and the word is not switched off;
2. the app records heads ([a new app does](hand-over.md#switching-it-on)).

Each refusal says what to do.

Even then, a node names a witness only while it can confirm points 1 and 2. It
trusts its last reading for 10 s. On a slow bucket the first tenures after a start
may be strict.

`serve --no-witness`, or `witness = false` in
[the node file](../reference/node-file.md), withholds the word. While such a node is
live, no tenure of the app names a new witness. That node also does not open its
store. A takeover that needs it waits. So before you use it: deploy the class back to
strict, let its actors be released, and drain the node.

A deploy that changes a class's mode to `peer-held` counts from the actor's next
tenure. One that changes it to another mode ends the tenure: the actor is let go
between two events, its sockets closed and its writes uploaded first.

## The bytes

### In the ownership record

A record that names a witness or a tail is in version 3: the lines of
[version 2](hand-over.md#the-bytes), and two more.

```text
wasmkeep-owner 3
b 5f0c1d2e3a4b5c6d
43
head 41 187 09abcdef01234567
set-at 42
lower-bound
idle-since -
witness -
tail w 0123456789abcdef0123456789abcdef 42
```

| Line | Content |
| --- | --- |
| `witness <node> <store>` | The witness of this tenure, and its store's id (32 hex digits). Only on a held record, and never the owner's own node. |
| `tail <node> <store> <generation>` | The store that may hold writes of that generation |

`-` means none. A record has one witness or one tail, never both. With neither, it is
written in version 1 or 2.

### Between nodes

The owner and a takeover send signed calls to `/_wasmkeep/witness` on the witness's
cluster port. A body begins with the line `wasmkeep-witness 1`, then one byte for the
kind, then 16 bytes for the store's id.

| Kind | Call or answer | What it says |
| --- | --- | --- |
| 1 | `append` | Hold this segment |
| 2 | `landed` | The bucket has this tenure up to here |
| 3 | `seal` | Take nothing more for this tenure, and return what is above this position |
| 4 | held | The segment is on disk, synced |
| 5 | no room | Not held |
| 6 | noted | The answer to `landed` |
| 7 | tail | The answer to `seal`: the segments above that position |
| 8 | failed | Refused, or an error |

An answer under another store id counts as no answer.

### On the witness's disk

`<data_dir>/witness/` holds the store's `id`, and a directory for each tenure under
`tenures/`: the segments, where the tenure began (`base`), how far the bucket has it
(`landed`), and whether it is sealed. `<data_dir>/witness-apps/` says which life of
each app the store last served. `<data_dir>/witness-beat-<id>` has the store's
[beat](#an-older-copy-of-the-disk).

An actor whose name has characters that a file name cannot carry is stored under `H`
and a digest of its name.

**The store's id is never replaced in place.** A node that comes back under its name
with an empty disk has another id. Its "I hold nothing" is then not taken for an
answer. A failed sync stops the store until the node starts again: it never answers
"held" for bytes that may not be on disk.

### A full disk

Two writes must go on when the disk is full. A **landing** is written down before the
segments that it covers go, so without it nothing is ever freed. A **seal** is written
down before a takeover gets the tail, so without it an actor whose owner died stays down.

So the store keeps 4 MiB for them, in the file `<data_dir>/witness-reserve`:

- **It is made before the store holds its first segment.** While it is not there, the store
  answers "no room" to a new segment, of every app, and the owner's write waits for the bucket.
  A segment that is held already is still said to be.
- **A landing or a seal that finds the disk short removes the file,** and is written then. No
  other write does that, an append least of all.
- **It is made again** before the next append, once the disk is not
  [almost full](../operate/troubleshooting.md#node-not-ready) with it.
- **A start does not need it.** A store on a full disk opens, and lands and seals with what an
  earlier process kept. If it holds segments and has no such file, it makes one then, or logs that it cannot.

**Another program can take the freed room first,** or the file system can be out of inodes.
Then the call fails, the takeover waits, and nothing is lost. Make room on that volume, and
delete no actor or witness files.

**Removing the file may free nothing.** Where its blocks belong to a snapshot of the volume or to
a copy that shares them (a reflink), they stay in use. With thin storage the volume itself can be out of
blocks while the file system still counts some as free. Leave more room than 4 MiB there, and watch the
pool under it too.

### An older copy of the disk

A disk put back from a snapshot has the store's id, and not its newest writes. The node tells it from the right one by a number, the store's **beat**.

- **Counting.** Before each write of an app's lease, every 2 s, the node raises the number
  if the store changed since the last one: it took an append, a seal or a landing. A start
  counts as a change, since the process before may have died between a change and its
  number. The file has a line for each app, with the number that the app's lease may say.
  One fsync for all apps, and none at rest.
- **The run.** Each start draws a random mark, which goes with its numbers. An older copy
  that nothing could tell goes on and draws numbers of its own, and each of the two disks
  then has what the other lacks. Their numbers alone could agree. A process draws no number
  for an app before its own first write of that lease is acknowledged: until then a write of
  the process before can still land, and its run must be on the disk. After that the lease
  names one of two runs, and the line has both.
- **The order.** A change is on disk, then it counts, then it is answered. The number is on
  disk, then the lease says it. So the disk is never behind its own lease, wherever the
  process is killed. If the disk takes longer than 0.5 s or refuses, the lease is
  written with the number before: it is never late for this.
- **Comparing.** At an app's start, before the first write of its lease, which would destroy
  the evidence, the node opens the store and reads what that lease says of it. The disk is
  older if the app's own line has a lower number, or does not have that run. No file or no
  line has none. The store answers `503`, and draws no number, until every app that the
  process serves from this data directory was compared, but for 20 s at most after it was
  opened. An app that is listed but does not start costs these 20 s at each start. An app
  that the node serves no more is not waited for, and keeps its line: its
  lease still says its number.
- **Then** `witness/` is renamed to `witness-older-<id>`, and an empty store with a new id
  is opened, for every app of the process. Nothing it had is used. An owner that lives
  names another store ([Changing the witness](#getting-the-level-back)). A takeover that
  needs the old one waits.
- **The lease goes on naming the old store with its number** (`witness-past`, the last 8
  stores). A copy put back a second time is found out too, and the right disk is
  recognised when it comes back.

An app that starts later than that is compared with its own line, so nothing the others
counted meanwhile hides its evidence. The others lost nothing by the answers they had
until then: their own leases said nothing that the disk lacks. But if one of them had a
write held on the older copy in that time, each of the two disks has something that the
other lacks. That app's lease then names a run that the right disk did not go through. So
the right disk is set aside too when it comes back, and the takeovers go on waiting: a
person has to choose. The same happens without such a write if the process died before
the late app came: its lease names the run, and nothing says whether it held something.

The words are on line 12 of the lease: `witness-beat=<n>:<run>`,
`witness-past=<id>:<n>:<run>` and `witness-older=<id>`. The limits of detection are
[in the guide](../operate/cluster-operations.md#a-witness-with-an-older-disk).

## Writing

1. The owner cuts the write into a segment, as for any class. It puts the segment
   into the queue for the bucket, and sends it to the witness.
2. The witness writes it to disk, syncs it, and answers "held".
3. The owner answers the caller if all of this is true:
   - "held" came within 1 s;
   - the backlog, with this segment, is at most 4 MiB, and its oldest segment at most
     2 s old;
   - the owner still holds the actor. This is checked after the answer, under the
     hold's lock.
4. The queue is uploaded in order, one segment at a time.
5. When a segment is in the bucket, the owner tells the witness, which drops it.
   Nobody waits for this. One such call at a time for each actor: what lands meanwhile is
   told after it, and only the last, which stands for all before it. A node has at most 32
   such calls to one witness under way. A landing waits for its turn as long as it takes; no
   write and no end of a hold waits for it. Landings are told after the level ended, too,
   also of a segment that the witness never answered: it may hold it all the same, its
   answer late or lost, and it would keep it for good. When the hold ends, the owner tells the last landing once
   more, for the messages that were lost. What a witness is not told counts against
   what it may hold.

The hold's acknowledged head moves at the acknowledgement: here, at the witness's
answer.

Why the hold is checked after the answer: the lease may have run out while the call was
under way, and another node may have sealed the tenure since. An answer that comes then
is no acknowledgement. The event fails.

If step 3 does not hold, the write waits: until the backlog is small enough again, or
until its own segment is in the bucket. Only the event's own time limit ends this
wait. The event then fails, and the actor is given up.

| The witness | This write | The level |
| --- | --- | --- |
| "held" within 1 s | Answered, if the backlog is within its bounds | Goes on |
| "no room" | Waits for the bucket | Goes on; the next write asks again |
| An error, or nothing within 1 s | Waits for the bucket | Ends. It may [come back](#getting-the-level-back). |

A segment larger than 4 MiB is not sent to the witness. If the bucket got a segment
that the witness does not have, the owner tells the witness before the next append,
since each append must follow the one before.

**A store's bounds:** 256 MiB in all, shared between the apps that the node serves,
and 8 MiB or 8,192 segments for one tenure. Beyond that it answers "no room".

**What waits for an empty backlog:** `storage.flush`, `delete-self-durable`, a reset,
and the snapshot of an actor at rest. A `storage.flush` first sends what its event has
committed, and then waits. So it means the same as in any class: the bucket has every
write that was committed before the call. A move, a drain, a sleep and a clean stop flush
first.

**A snapshot under steady writes** does not wait for an empty backlog. After 64
segments the database is copied at the end of an event. The copy is sent only once the
bucket has the segment at that position. After 10 s without it, the snapshot is given
up and tried again 30 s later. All waiting copies on a node share 64 MiB.

## Naming the witness

An acquisition names no witness. The owner names it right after the restore:

1. It chooses a store: among the live nodes of the app that announce `witness`, have a
   store and a cluster listener, and are neither draining nor suspected, the one with
   the highest rendezvous weight for the actor. The owner is left out.
2. It tells that store where the bucket's head is, and waits for the answer under the
   expected id.
3. It writes the ownership record again, at the same generation, with this witness.
4. Once that write is known to have landed, it answers writes on the witness's word.

So a record never points at a store before that store has answered. A tenure that is
lost before step 3 has acknowledged only what the bucket has.

A tenure without a possible witness is strict, and asks again later.

## Getting the level back

Two things bring back a level that ended.

**Resuming** on the same store, with no write to the record. The owner asks the store
after 1, 2, 4, 8 and 16 s, then every 30 s, while its node is there and serves. A level
that ends again within a minute doubles this pause, up to 5 minutes.

**Writing the record again,** with another store or with none:

| What happened | The record then names |
| --- | --- |
| The tenure began with a tail, and resolved it | A witness, or none |
| It has no witness, and one can be chosen now | That witness |
| The witness's node answers with another store id | Another witness, or none |
| The witness's node is asked to drain, is drained, or withholds the word | Another witness, or none |
| The witness's node was away for 2 minutes after the level ended | Another witness, or none |
| The witness was silent for 2 minutes, and another node can be chosen | That node's store |

The first rewrite comes 10 s after the start of the tenure at the earliest, except the
first naming, which comes at once. Then there is one in 5 minutes at most.

The rules for a second write of the record. Code and tests name them W1 to W8:

- **W1.** Only while the tenure is strict and its backlog is empty. So nothing that
  was acknowledged is only on the store that the record leaves.
- **W2.** The write is conditional on the hold's own version. If a takeover came first,
  it fails, and the hold is over.
- **W3.** The generation stays.
- **W4.** A tenure never writes the same record twice: each store once, 8 stores at
  most, and "no witness" once. Otherwise a late copy of an earlier write could land on
  it. A tenure with nothing left to write stays as it is.
- **W5.** First the store answers, then the record is written, then writes are
  acknowledged there.
- **W6.** A write without an answer is sent again, the same bytes on the same
  condition, until the outcome is known. Until then the tenure is strict. If the hold
  ends first, its release looks for exactly these bytes.
- **W7.** The new record carries the tenure's acknowledged head, set at its own
  generation: the new store knows nothing of what came before.
- **W8.** A store learns of a tenure only by an append or a seal. Telling it where the
  bucket is creates nothing.

An answer to a question that was asked before the level ended does not count for the
level that came back.

## Taking over

The record says whether a witness may hold something that the bucket lacks. The rules
of the record. Code and tests name them 1 to 7:

1. **An acquisition never drops a pointer.** Over a held record that names a witness,
   it writes that witness as its tail, with the old generation. Over a record with a
   tail, it copies the tail.
2. **The tail is resolved before the restore** (below).
3. **A release drops the tail only if it was resolved** and the restore was verified.
4. **One witness or one tail.** A tenure with a tail is strict until the tail is
   resolved.
5. **A release drops the witness only if the backlog was empty.** Otherwise the witness
   becomes the tail, at the hold's own generation.
6. **A later generation in the bucket covers the tail.** That generation uploaded only
   after it had resolved the tail. The store need not be asked.
7. **A pointer is written in version 3 or not at all.** If the node cannot confirm that
   version 3 may be written, it refuses the acquisition, and keeps the release waiting.

**Who else reads the pointer.** A record with a witness or a tail is never proof that
the bucket has every acknowledged write:

- An idle limit, and the removal of ended actors, leave such an actor alone.
- `wasmkeep cluster verify` lists it as waiting if its holder is gone, and does not
  hold it against the history.
- `wasmkeep actor export --require-owner-match` refuses it.
- `wasmkeep cluster forget`, and the automatic removal of old leases, keep the node
  that it names.
- A whole-app `backup restore` in place drops the pointer on purpose, with the writes
  behind it, and prints a warning for each such actor.

### Resolving a tail

1. List the actor's history. If its head is of a later generation than the tail, the
   tail is covered. Go to step 5.
2. Ask the named store to seal the tail's generation at that head, for 5 s at most. From
   then on the store takes nothing more for it: a late write of the old owner is refused,
   and never acknowledged. If the store says that the head is behind what it knows, list
   again, three times at most.
   If it does not answer, or answers with an error or as another store, and this very process owned the actor in that tenure,
   [its own copy](#when-the-owner-lives-and-the-witness-does-not) stands in for it.
3. Check that the segments it returns are one chain on the listed history. Upload them
   in order, under the keys that their owner would have used.
   A late segment of an earlier generation may stand at the end of the listed chain,
   where the tenure did not begin. As long as the store knows of no landing of this
   tenure, it then returns the whole tenure from its beginning. It is uploaded only if
   a restore with it ends at its last segment. Once the store knows of a landing, such a
   head only means that the listing is behind.
4. Tell the store that they landed.
5. Restore from a new listing, which must show the last segment uploaded. When the
   restore is verified, the tail is resolved.

Each step can be repeated. A seal asked twice gives the same answer, and an upload
writes the same bytes under the same key. If the old owner uploads the same segment at
the same time, nothing is harmed.

If the new owner is the witness itself, it asks its own store.

If the tail cannot be resolved, the actor stays unavailable (`503`). The node tries
again after 1, 2, 4, 8, 16, then 30 s, and logs the store that it waits for.

### When the owner lives and the witness does not

An owner gives an actor up when its uploads fail for about 21 s, and the tail then names
the witness. If that witness is dead, the owner has the same writes: each was in its own
queue first. So it keeps them in memory when the hold ends, and its own next takeover uses
them where the witness does not answer, or answers with an error or as another store. The rest is as above: the same check of the chain,
the same keys, the same restore.

- **Step 1 comes first.** A later generation in the bucket covers the tail, and the copy is
  not looked at. This protects the strict writes of a node that resolved the tail and died
  with it still in its record. Like every takeover from a strict owner that died, it rests
  on a listing that shows them.
- **Only what was acknowledged.** The queue is cut after the last write that was
  acknowledged on the witness. A write that was answered with an error does not come back
  from it.
- **Nor from the witness, once the actor ran without it.** The witness may hold such a
  write: the owner asked it to, and the answer came too late, was lost, or found the backlog
  full. The owner knows whether it asked. If it did, it writes its record anew, without the
  tail, before any code of the actor runs: one conditional write, the
  [anchor](hand-over.md#which-history-is-the-actors). No takeover asks that witness from
  then on, and its store lets the bytes go [by the record](#when-a-store-forgets). So what
  the actor's reads show is what every later owner finds. If the write fails, the event is
  not run (`503`) and the actor is given up, as after any anchor that fails. An owner that
  did not ask writes nothing more: its witness holds nothing that was not taken up.
- **Nothing may be left, and that is kept too.** The last acknowledged write can land while
  a later one, not acknowledged, is still queued, or just after the hold ended. The tail
  names the witness all the same. The copy is then empty, and says so: one is kept exactly
  when the release names a tail.
- **The record is read once more** before the first upload. If it no longer carries this
  tail, the loss was accepted, and nothing is sent.
- **"Behind" is an answer,** and every refusal by the named store reads as that. Then the witness is asked again, and the copy is not used.
- **No seal is needed.** It keeps an old owner from acknowledging more. Here the old owner is
  this process, and its hold ended before the copy was taken.
- **One life of the app.** The copy goes when the app is deleted: generations begin again in
  the next one, and the chain check compares numbers, not bytes.

The node takes the actor again by itself, as [the witness](#without-a-call) would, since
a request may go to another node, which has no copy. That node takes the actor for a moment
when it is asked, after 1, 2, 4, 8, 16 and then every 30 s, and lets it go when the witness
does not answer. So the owner's tries that met such a node, or failed within a second for
another reason, are made again a second later, twice at most, all at once. A record written
more than 10 s ago (the bucket's time on it, against this node's clock) is of a node that has
the actor, and gets no quick try; a wrong clock changes the pace only. For the first ten minutes the owner tries every 15 s, later ever
less often. Copies take 64 MiB at most in a
process, an actor's whole or not at all, and the oldest goes for a new one. After an hour, or
with the process, a copy is gone, and the actor waits for the witness as before.

**A node that drains takes no actor,** and a peer has no copy to give it to. So its copies
wait until it serves again. It says so in its log when it reports `drained`, and when it stops
([what to do](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness)).

### Without a call

An event starts a takeover, and nobody may call the actor for a long time. So the
witness starts the takeover itself. Twice in 15 s it looks at its own
tenures that hold bytes. It starts one if all of this holds:

1. nobody called about the tenure for 15 s;
2. the actor's record still points at this store for this tenure;
3. no live node holds the actor, and none is taking it here;
4. no request to delete or to restore the actor waits.

It takes the actor as `wasmkeep actor move` to this node would, and lets it go when the
takeover has restored it: the bucket then has the writes. A witness that drains asks a
peer to take the actor. Four at a time in the process, the longest quiet first.

This decides nothing about ownership: of two that try to take the actor, one wins, as
always. After an accepted loss the record has no pointer, so nothing starts.

**Again later.** While a live node holds the actor, the witness looks again after 15 s,
then ever later, up to a minute. After a takeover that failed, up to five minutes. It
gives a tenure up only where the record proves that nobody will ask for it: the record is
gone, of a later generation, or the tenure's own release without a pointer. A record that
cannot be read, or that is older than the tenure, is read again.

**An actor stored under a digest** is looked for in a listing of its class's records,
once its tenure was quiet for five minutes.

**A new actor** is never missed: its first snapshot is in the bucket before its first
event runs, so before a witness holds a write of it.

### Accepting a loss

If owner and witness are both lost for good, say so:

```bash
wasmkeep actor accept-loss --app acme/shop --node n3 --bucket s3://my-bucket/prefix
```

or name one actor in place of `--node`, or beside it: then only if it waits for that node
([how](../reference/cli.md#wasmkeep-actor-accept-loss)). The command takes a record that carries a pointer and whose holder
is free. It writes it one generation up, naming nobody, with no pointer and no recorded
head. The writes that only the witness had are given up. This cannot be undone.

In an app that [goes by its ownership records](hand-over.md#which-history-is-the-actors), the head and its `set-at` stay if the bucket has
that head ([ADR 0068](../adr/0068-which-history-is-an-actors.md)). One that only the
witness had goes: no restore would ever reach it. The record names in its line `in-bucket`
the last head that the bucket had confirmed to that hold, and this one takes its place,
with the same `set-at`. So an upload that was left out before is not taken for the history
now. With neither in the bucket the head is `unknown`. The record then has a last
line, `loss-accepted <generation>`: whose writes were given up. Every later record of the
actor carries it, until the next accepted loss.

A record names its witness even when the backlog is empty. So after such a loss every
actor of that pair waits, also those that lost nothing.

## Draining and stopping a witness

- **A node asked to drain** refuses new appends. This ends the level of the tenures that
  ask, and their owners name another store. The node reports `drained` once its store
  holds nothing of the app, or after 30 s with bytes left, which it logs.
- **`drained` does not mean that no record names the node.** The node counts such
  records, and logs the count each minute. Before you remove a node for good, wait for
  zero. `wasmkeep cluster forget` refuses a node that a record names.
- **A process that stops** answers "no room", and waits 10 s at most for the tenures
  that had a call in the last 3 s. Nothing is deleted. It comes back with the same
  store.

## When a store forgets

**A tenure is over** for its store once a later tenure of the same actor is on that
store. That later record named the store without carrying a tail, so nothing older was
owed. The store then refuses appends for the older one. Once it holds nothing, its files
are removed. The newest tenure of each actor stays: it refuses late appends, and it tells
a takeover with an old listing that it is behind.

**Bytes that nobody reported as landed** stay after an owner that was killed, or a
message that was lost. An hour after the last call about them the node asks the bucket, 16
tenures every 10 minutes:

1. **By the record.** The tenure is over if the actor's ownership record is of a later
   generation, or of this one and names nobody, and carries no pointer to this generation
   or an earlier one. Then the bytes go. A record loses such a pointer in three ways
   only: the backlog landed, a takeover resolved the tail, or an operator accepted the
   loss. In the last case the bucket may never have had these bytes. Five seconds after
   its start a node logs which of its tenures were given up while it was away (of the
   first 100, and as long as the record still shows it): until the sweep comes, an hour
   after the start, a person can still save them.
2. **By the history,** if the record does not say so. The bytes go up to the last
   segment held, if the bucket has that very segment, byte for byte, and lists every
   earlier one. A snapshot or a later generation is not enough: it can also stand there
   after an accepted loss, or come from a restored archive.
3. **By the absence of a record,** the most dangerous of the three. See below.

Anything unclear keeps the bytes: an unreadable record, a removal's mark, a listing cut
short, no answer. They are dropped 64 segments at a time, so that other calls need not
wait. If a call about the tenure comes in between, the sweep stops there.

<a id="an-actor-without-a-record"></a>
#### An actor without a record

These bytes may be the only copy of acknowledged writes, and there is no record left that
could name them. An actor whose record was removed has none. But neither has an actor
that is looked for in the wrong bucket, or in one that was put back. So the bytes go only
if **all** of this holds:

| What must hold | Why |
| --- | --- |
| The app's generation floor is at the tenure's generation or above | A removal raises the floor before it takes the record away. A lower floor says that no removal did this. |
| The node has a marker on its disk for this very bucket, prefix and app, with the id of `reclaim-root` in the bucket | A store on a disk outlives its bucket. In another bucket every record is absent. |
| The floor was never seen lower than before under this marker | It tells a bucket that was put back to an earlier state |
| The tenure began after the time in the marker | Only such bytes are known to be of this bucket. A new marker is dated after every tenure that is there already, so what is older than the marker always stays. |
| The app is not deleted, not being restored, and still in the life that this node serves | In a restore, records are absent for a while |
| This node's lease is valid, before these reads and after them | A node that was fenced decides nothing |
| The record was absent at two judgements, an hour apart at least | One wrong answer deletes nothing |

If one does not hold, or cannot be read, the bytes stay, and are looked at again an hour
later.

An actor whose store name is [a digest](#on-the-witnesss-disk) must first be found: the
node lists the records of its class. If it is found, it is judged as any other. If not,
two whole listings a day apart stand for the two judgements, and every other line of the
table must hold too. A listing in which a key could not be read does not count.

**An app that was deleted.** A node that sees the deletion removes what its store holds
of the app. A node that was away finds out at its next start: the app was created again
since. It removes the old bytes before it answers any call, as the new app's generations
begin again.

A restore of the whole app removes nothing from a store. But it drops the pointers, so
no takeover asks for these bytes any more. The sweep lets them go later, by the rules
above.

## Failure cases

`sim` means a simulation in `sim/tests/`. The simulations also run with a rule left out,
one at a time, and must then lose a write or find an actor that nobody can serve.

### Writes

| Case | What happens | Test |
| --- | --- | --- |
| The owner is killed under writes | The next owner has every acknowledged write | `the_owner_killed_under_writes_loses_nothing_acknowledged`, sim `every_takeover_keeps_what_was_acknowledged_or_waits` |
| The same, in an encrypted app | The same | `the_owner_killed_in_a_sealed_app_loses_nothing_acknowledged` |
| The witness is killed | Writes go on, strict | `the_witness_killed_leaves_writes_strict_and_whole` |
| The answer comes after the lease ran out | Not acknowledged | `an_answer_after_the_lease_ran_out_is_not_an_acknowledgement` |
| No room, or a silent witness | The write waits for the bucket | `no_room_and_a_silent_witness_wait_for_the_bucket` |
| The backlog is full | Writes wait until it shrinks | `the_bounds_hold_a_write_until_the_backlog_shrinks` |
| The hold ends with a backlog | The record keeps the witness as a tail | `a_hold_that_ends_with_a_backlog_keeps_its_witness`, sim `every_end_of_a_hold_with_a_witness_keeps_what_was_acknowledged` |
| The disk of the witness fails | It never answers "held" | `a_disk_failure_poisoning_the_store_never_answers_held` |
| The disk of the witness is full | What it holds lands and is freed. New writes wait for the bucket until there is room again | `a_landing_on_a_full_disk_frees_it`, `a_full_disk_still_lands_and_seals` |
| The witness's process is killed in the middle of a file | That segment is not held | `a_torn_file_after_a_kill_is_not_held` |
| Steady writes, never an empty backlog | Snapshots are taken all the same | `steady_writes_are_snapshotted_and_a_takeover_replays_little`, sim `a_tenure_under_steady_writes_is_snapshotted_and_taken_over_whole` |

### Takeovers

| Case | What happens | Test |
| --- | --- | --- |
| The new owner dies before its upload | The tail stays for the next one | `the_taker_killed_before_its_upload_keeps_the_tail` |
| All nodes stop while the bucket is slow, and nobody calls the actor afterwards | The witness brings its writes into the bucket | `writes_owed_after_a_stop_come_home_though_nobody_calls` |
| Then the owner comes back, and two nodes take the actor at once | One wins; no write is lost | `the_owner_back_and_two_takers_at_once_lose_nothing` |
| The witness is lost while it does so | It goes on when it is back | `a_witness_lost_while_it_brings_writes_home_does_it_when_it_is_back` |
| The loss was accepted meanwhile | Nothing starts | `writes_whose_loss_was_accepted_are_never_brought_back` |
| The witness drains | A peer takes the actor | `a_draining_witness_has_a_peer_bring_its_writes_home` |
| Many actors at once | Four at a time | `many_actors_come_home_a_few_at_a_time` |
| A new actor on a bucket that takes nothing | No write is acknowledged yet, and none is on the witness | `no_write_is_on_a_witness_before_the_bucket_has_the_actor` |
| The old owner uploads late | The same segment; no harm | `an_owners_late_upload_beside_the_tails_is_the_same_segment` |
| The witness is dead, and the owner gave the actor up | The owner brings its writes into the bucket and serves | `an_owner_that_lives_needs_no_witness_for_its_own_writes`, sim `an_owner_that_lives_serves_without_its_witness_and_nothing_given_up` |
| The same, and every acknowledged write had landed: one that was not acknowledged was left | The owner serves; its record named the witness all the same | `an_owner_with_nothing_owed_needs_no_witness_either`, sim `a_hold_that_owes_nothing_and_does_not_say_so_is_caught` |
| The same; the owner runs the actor and dies before a write of its own; the witness is back with the write that was not acknowledged | That write stays out: the owner's record let go of the witness before the actor ran | `a_refused_write_on_the_witness_stays_out_once_the_owner_ran_without_it`, sim `an_actor_run_before_its_record_let_go_of_the_tail_is_caught` |
| The same, and the loss was accepted meanwhile | Nothing comes back | `an_owner_brings_nothing_back_whose_loss_was_accepted`, sim `a_queue_used_after_the_loss_was_accepted_is_caught` |
| The same, and another node served the actor since | A later generation covers the tail; the copy is not looked at | `what_the_owner_kept_stands_in_for_a_silent_witness_only`, sim `a_queue_looked_at_before_rule_6_is_caught` |
| Owner and witness are both dead | The actor waits until the loss is accepted | `both_killed_the_actor_waits_until_the_loss_is_accepted` |
| The witness's disk is full | It seals and gives the tail all the same, of a tenure that it never saw too | `a_seal_on_a_full_disk_gives_the_tail`, `a_full_disk_still_lands_and_seals` |
| It is full, and somebody else takes the room that was kept | The takeover waits, and nothing is lost | `room_that_somebody_else_takes_loses_nothing` |
| The witness's disk was replaced | Its answer does not count | `a_seal_answer_from_the_named_store_only`, sim `another_store_empty_answer_is_caught` |
| The listing is behind | Listed again, never restored short | `a_covered_tail_asks_nobody_and_failures_keep_it`, sim `a_restore_that_does_not_reach_the_tail_is_caught` |
| A late segment of an earlier generation is in the way | The tenure's own chain is uploaded | `a_tail_on_a_base_below_a_late_segment_of_an_earlier_generation` |
| The recorded head was collected, and a tail waits | The tail must still be resolved | `a_collected_head_does_not_stand_for_the_witnesss_tail` |
| Version 3 may not be written just now | The pointer stays; the acquisition is refused | `a_pointer_is_never_dropped_by_a_closed_gate`, `a_withheld_word_closes_the_gate` |
| A sleeping actor with open sockets, nothing owed | It wakes without a tail | `a_drained_parked_hold_wakes_with_a_witness` |

### Changing the witness

| Case | What happens | Test |
| --- | --- | --- |
| The witness restarts | The level comes back on it; the record is not touched | `a_restarted_witness_is_resumed_without_a_release`, `a_stopping_witness_is_not_taken_for_one_that_left` |
| Its store is replaced | Another store is named, then the owner may die | `a_replaced_witness_store_is_renamed_and_the_owner_killed` |
| The only possible witness drains | The record names none | `the_only_peer_draining_leaves_a_record_with_no_witness` |
| The owner is lost before it named a witness | The takeover needs no store | `a_tenure_lost_before_its_restore_leaves_no_tail` |
| A rewrite meets a takeover, a lost answer or a late copy | Nothing is lost | sim `every_rewrite_keeps_what_was_acknowledged_or_waits` |
| A rewrite landed without an answer, and the hold ends | The release finds it | `a_release_adopts_a_rewrite_whose_answer_was_lost` |
| A pointer that was written before | Not written again | `a_tenure_never_writes_a_record_twice`, sim `a_store_named_again_in_one_tenure_is_caught` |

### The store

| Case | What happens | Test |
| --- | --- | --- |
| The witness restarts | Same store, same bytes, still sealed | `a_replayed_append_writes_one_file_and_a_seal_survives_restart` |
| A late append for a tenure that is over | Refused | sim `an_append_to_a_tenure_that_is_over_is_caught` |
| The landing was never told, and the segments were collected | Swept by the record | `a_tenure_whose_landing_was_lost_is_swept_though_its_segments_were_collected` |
| A takeover may still need the bytes | Kept | `a_tenure_the_bucket_does_not_hold_is_kept_for_its_takeover` |
| The bucket is another one | An absent record proves nothing | `another_bucket_with_a_floor_takes_no_tenure_for_removed`, `an_absent_record_is_no_removal_without_its_ground` |
| An app was deleted and created again | Its old tenures are gone before the first call | `an_app_created_again_never_meets_its_old_tenures` |
| A draining store holds bytes that nobody reports | `drained` after 30 s, with a line in the log | `a_drain_with_leftover_bytes_reports_once_bounded` |
| The disk is an older copy | It is set aside before it answers, and takeovers wait; the right disk brings every write | `a_witness_put_back_from_an_older_copy_answers_nothing`, sim `an_older_copy_never_serves_less_than_its_lease_said` |
| Two disks of one store that parted | Once a lease named the run, neither passes for the other, whatever their numbers | `a_change_on_an_older_copy_is_known_to_be_missing_on_the_right_disk`, sim `starts_that_do_not_tell_their_numbers_apart_are_caught` |
| A lease write of the process before lands during the start check | The disk has its run | `a_lease_write_that_lands_late_leaves_the_right_disk_known`, sim `a_number_drawn_before_the_first_lease_landed_is_caught` |
| An app that the node serves no more | Not waited for; its line stays | `an_app_that_is_served_no_more_is_not_waited_for` |
| The process is killed at any step of the beat | The right disk is not taken for an older one | `the_right_disk_is_never_taken_for_an_older_copy`, sim `a_lease_written_before_the_beat_is_caught` |
| An older copy, and an app that starts later than another | Set aside for both | `an_older_copy_found_by_a_later_app_is_set_aside_for_all`, sim `an_app_counted_before_its_lease_is_compared_is_caught` |
| A stop | It waits only for tenures in use | `a_stop_waits_for_live_tenures_only` |
| A whole-app restore is prepared | The store keeps what it holds | `a_restore_fence_keeps_what_the_witness_holds` |

## Known limits

- **A listing that lags.** Rule 6 and the restore need a listing of the bucket that shows
  what landed before it was asked. S3 promises that. If a bucket hid the strict writes of
  an owner that died, the next one would restore below them: with a witness, with an
  owner's own copy, and in a class without either. A store catches one case more than a
  copy does: a listing behind what other nodes told it had landed.
- **Two stores lost under one tenure.** The tenure has then written "no witness" once
  and cannot do it again. Its record goes on naming a store that left. `cluster forget`
  refuses that node, and a takeover waits for it. Move the actor
  (`wasmkeep actor move`), or let it sleep: the next tenure starts fresh. It is counted
  as `spent`.
- **A bucket slower than the writes** for longer than 10 s gives no snapshot. A takeover
  then replays more.
- **`actor restore` waits** while the actor waits for a witness. Accept the loss first.
- **A witness's disk put back from an older copy** is detected at startup
  ([how](#an-older-copy-of-the-disk)), except for changes that no lease had said yet:
  about the last 2 s before the witness died
  ([each case](../operate/cluster-operations.md#a-witness-with-an-older-disk)).
- **A bucket cloned with other tools** has the same `reclaim-root`. A node that is
  pointed at the clone sees another bucket only if the clone's floor is lower.
- **A bucket put back by hand to an earlier state** may name a tail whose bytes were
  swept since. The takeover waits until the loss is accepted.
- **Bytes of an app that the node no longer serves** are not swept
  (`wasmkeep_witness_orphan_bytes`).
- **An actor whose name is longer than about 200 characters,** as its keys encode it,
  waits for a call: its keys hold a digest, and nothing tells the name. The witness logs
  it once.
- **Batched classes** do not use a witness.

## What to watch

| Metric | What it says |
| --- | --- |
| `wasmkeep_witness_tenures` | Tenures at the level (`peer`) or strict, and why |
| `wasmkeep_witness_backlog_age_seconds`, `wasmkeep_witness_backlog_waits_total` | How far the bucket is behind, and writes that waited for it |
| `wasmkeep_witness_calls_total`, `wasmkeep_witness_call_seconds`, `wasmkeep_witness_fsync_seconds` | The calls, on both sides |
| `wasmkeep_witness_rewrites_total`, `wasmkeep_witness_resumes_total` | Changes of witness, and levels that came back |
| `wasmkeep_witness_bytes`, `wasmkeep_witness_sweeps_total` | What a store holds, and what the sweep did with it |
| `wasmkeep_witness_owed_total`, `wasmkeep_witness_owed_oldest_seconds` | Takeovers that the witness started itself, and how long the oldest writes wait since a first try failed. Alert above 600 |
| `wasmkeep_witness_reserve_missing` | Stores that gave back the room they keep for a [full disk](#a-full-disk), and hold nothing new |
| `wasmkeep_witness_older_stores` | Stores set aside as older copies of the disk. Alert above 0 |
| `wasmkeep_owner_tails_total`, `wasmkeep_owner_tails_bytes` | Copies that owners kept of what they gave up. `no_room` means that an actor can wait for a dead witness |

All are in [the reference](../reference/metrics.md).
