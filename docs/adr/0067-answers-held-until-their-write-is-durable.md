# 0067. Answers held until their write is durable

- Status: proposed, 2026-12-29. **Its first step is built** (2026-12-30): the capture by the upload task of
  [section 4](#4-a-capture-does-not-wait-for-the-running-event), for `batched` classes, [as written below](#as-built).
  **Its second step is built as a preview** (2026-12-31), for 0.31: the mode `gated`, its gate and the held answers
  ([as built](#as-built-the-mode-and-the-gate)), the flush in front of [every other way out](#as-built-the-other-ways-out),
  [what the host does by itself](#as-built-what-the-host-does-by-itself), [how a hold ends](#as-built-how-a-hold-ends),
  its [metrics](../reference/metrics.md#batched-writes) and its
  [page in the guide](../build/what-saved-means.md#gated-writes). It was a preview until 0.33, when it had run
  [under kills and bucket trouble](../../bench/results/2027-01-02-gated-writes/README.md) on a real cluster. Not built: a component of WASI 0.3 in such a class. There is
  a model of it, `sim/tests/madsim_gated.rs`, and it [changed the design](#what-the-model-changed).
- Amendment **built**, 2027-01-01: [room for held answers](#amendment-of-2027-01-01-room-for-held-answers).
  The limits of section 5 were looked at after an answer was there, so they could be passed. The amendment makes them a
  bound, and has a model, `sim/tests/madsim_gated_room.rs`. [What the code does otherwise](#as-built-the-room).
- Issue: [#816](https://github.com/WasmKeep/wasmkeep/issues/816)
- Follows: [ADR 0007](0007-replication-protocol.md) (the acknowledgement rule),
  [ADR 0034](0034-batched-plain-writes.md) (one segment in flight; it reserved the name
  `gated` for this), [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (`peer-held`), [ADR 0049](0049-sharding-on-the-directory.md) (sharded maps) and
  [What saved means](../build/what-saved-means.md)
- Would amend, if accepted: ADR 0034 (sections 2, 3, 4, 8 and 12), and the text of
  `exec-durable` in the interface. No signature changes.

## Context

An actor of a `strict` class uploads the writes of one event, and waits. Then the next
event runs. So it makes one durable write for each round trip to the bucket, however many
callers it has, and a read waits in the same queue.

- With 100 ms added to each upload, eight writers got 9.4 writes a second in all, as one
  writer did, and waited 843 ms each. Four readers beside four writers waited 422 ms,
  though a read asks the bucket for nothing
  ([#816](https://github.com/WasmKeep/wasmkeep/issues/816), local runs).
- With 200 ms added, a ledger made 4.8 durable writes a second, with one writer or ten
  ([measured](../../bench/results/2026-12-28-a2bf5d02-dirty-hot-ledger/README.md)).

A `batched` class does not help. Its plain writes share uploads, but an `exec-durable` keeps
its event, and so the actor, until the bucket has the write.

## The two ways, and the choice

**A. Hold the answers.** Events go on while a segment is in flight. Their commits go
together in the next one. Every answer, a read's too, waits until the segment that covers it
is durable.

**B. Join the backlog of `peer-held`.** Writes are acknowledged by the witness, one event at
a time, as today. Segments that wait for the bucket are joined into one upload.

**The choice is A,** as a fourth write mode, `writes = "gated"`.

| | A, `gated` | B, joined backlog |
| --- | --- | --- |
| What an answer means | The bucket has it, as in a strict class | Two nodes have it |
| Needs | A bucket | A bucket, a second node, and the recorded-head format |
| Lost with two nodes | Nothing acknowledged | What the bucket had not got yet |
| Latency of one write | One or two round trips to the bucket | A round trip to the witness |
| Stored forms | None of the history changes | **The history changes** (below) |
| What is there already | The uploader, its barriers, its checks, its model: ADR 0034 | The queue |

Why B changes the history: a segment has its number and its key before the witness gets it,
and the witness keeps it under that number. A takeover uploads what the witness returns
"under the keys that their owner would have used"
([witnesses](../protocols/witnesses.md#resolving-a-tail)). If the owner had joined segments
41 to 60 into one object, the takeover would write other bytes under key 41, or find a hole
at 42. A key names one transaction and one parent. So B needs a key for a range, which every
reader of the history must know: restore, collection, backup, and every older node. In A the
commits are joined **before** a segment is cut. The bucket sees what it sees of a `batched`
class.

B stays possible later, and a `gated` class whose segments are acknowledged by a witness
would give both. That needs a record of its own.

### What it gives

**Computed, not measured.** `r` is one upload. Callers send their next write when they have
their answer. One caller always waits `r`, in every mode. With more, a write that comes
during an upload waits for it and then for its own, so `n` callers get `n / 2r` writes a
second.

| | 30 ms | 100 ms | 450 ms |
| --- | --- | --- | --- |
| `strict`, any number of callers | 33 writes/s | 10 | 2.2 |
| `gated`, 8 callers | 133 | 40 | 8.9 |
| `gated`, 100 callers | about 1,000 (the actor's own speed) | 500 | 111 |
| `gated`, the most | about 1,000 | about 1,000 | about 280 (the cap) |
| One write, 8 callers, `strict` | 240 ms | 800 ms | 3.6 s |
| One write, 8 callers, `gated` | 60 ms | 200 ms | 900 ms |
| One read beside them, `strict` | up to 240 ms | up to 800 ms | up to 3.6 s |
| One read beside them, `gated` | at most 60 ms | at most 200 ms | at most 900 ms |

- *The actor's own speed* takes 1 ms for an event. A plain write in a batched class took
  0.7 to 0.8 ms at the median
  ([measured](../../bench/results/2026-12-23-5d1a9a01-single-operations-delayed-bucket.csv)).
- *The cap* is 1 MiB for a segment, 256 pages of 4 KiB (ADR 0034, section 2). It is reached
  at 128 writes in a segment if each changes two pages that no other one does.
- The formula was checked against a measurement of the same grouping, done in a client: ten
  writers at 200 ms got 24.2 writes a second and four got 9.7. It says 25 and 10.
- **What it does not give:** nothing for one caller at a time. Nothing for an event that
  calls out: it waits for the bucket first, and the actor with it.
- A class that writes less than once in two round trips has a short queue, and gains little.

For comparison, `peer-held` with way B: about 500 writes a second at any of the three, from
the estimate of ADR 0046 (1.9 ms), or about 50 from the median of the two-hour kill test
(19 ms). Without way B it falls to the rate of `strict` once the backlog is 2 s old.

## Decision

A `gated` hold is a `batched` hold, with a **gate** in front of all that leaves the actor.

### 1. Positions

- A **boundary** is a point in the write-ahead log where a segment may end (ADR 0034,
  section 2). It is marked at the end of an event, at `exec-durable` and `flush`, when the
  guest sets its answer, and at each commit after that in the same event.
- The **position** of something that leaves is the last boundary at the moment when the host
  takes it from the guest. All commits that it can speak of are at or below that.
- An answer that is set **inside an open transaction** can show rows that are not committed, and no boundary
  can be marked there. Its position is the next boundary: after the commit or the rollback, at the event's end at the latest.
- The gate is **open to a position** once the segment that covers it was uploaded while the
  hold was valid. That is the acknowledgement rule of ADR 0007, and nothing else opens it.
- **What a hold restored is not durable by itself** (G8). The gate starts open to it only if it is settled as
  [ADR 0068](0068-which-history-is-an-actors.md) says: the hold just before this one wrote the end of the history, or stamped it in its
  record. Otherwise the hold writes its record once more, before any guest code runs. An empty history is no exception, but for an
  actor that never had a record.

An answer leaves in pieces: the head, then each frame of the body. Each has its position.
So an event that answers and works on does not delay its answer, and a long body shows
nothing too early.

### 2. What leaves, and how it waits

| What leaves the actor | In the first step |
| --- | --- |
| The answer to a request or a call: status, headers, body | **Held.** The event ends, the actor goes on. |
| An error that the host answers for an event that ran (a trap, a cut) | Held the same way: a trap's text can come from the guest |
| `actors.call`, `call-many` | The event waits: a flush in place, then the call |
| Outgoing HTTP, `http-stream`, every connector | The same |
| `websockets.send` and `close`, and the outcome of `on-websocket-open` | The same |
| Files: write, delete, copy, a link | The same |
| Host jobs that answer from the local database | The same |
| `query`, `env`, clocks, random numbers, `self-address`, `websockets.connections`, `webhook`, alarms | Nothing leaves |
| A line in the log | **Goes out at once.** A log may name a write that is lost. |

**The rule is closed.** The list of what may pass without waiting is short and explicit. A
host function that is not on it flushes first. A test goes through every import of the actor
world and fails for one that is on neither side.

### 3. What a call means to the guest

| Call | In a `gated` class |
| --- | --- |
| `exec`, `exec-durable` | `ok` once committed on this node. Nobody outside learns of it before it is durable. |
| `flush` | As in every class: `ok` once the bucket has every commit made before the call. The actor waits. |
| `delete-self-durable` | As today |

- **After `exec-durable`** an event may assume: the row is there, later events see it, and
  what this event or a later one sends comes after it is durable. It may **not** assume that
  the bucket has it now. Code that needs to know that calls `flush`.
- **While an event waits** in `flush`, or in front of a call, no other event of the actor
  runs. When it goes on, the database is as it left it, and every earlier answer is free to
  go.
- **`exec-durable` fails less.** Its `internal` for a failed upload is gone: by then the event
  is over. The caller gets the host's `503` with `x-wasmkeep-outcome: unknown` in place of
  the guest's own words. A `flush` can still answer `not durable: still uploading`.
- **A plain `exec` is held too.** An answer that a strict class gives before the upload comes
  after it here. An app that wants the fast, weaker answer keeps `batched`.

ADR 0046 says that no call silently means less than it did. A caller loses nothing here. The
guest's `ok` does mean less, so the interface's text, the guide and the project file must say
it, and only a class that asks for the mode gets it. A class needs no rebuild.

### 4. A capture does not wait for the running event

Today the next capture is made between two events, or by an event that flushes. Under this
mode that would hurt: a quick write has ended and its answer is held. Behind it runs an event
that reads a slow request body for 30 s. The segment lands, and nobody captures the next one.
The quick writer waits 30 s for a stranger. In a strict class it would have its answer.

So the capture goes to the upload task. It needs no SQLite connection: it reads marked frames
of the write-ahead log, and sums that it keeps itself. What must stay with the connection is
the checkpoint. The two exclude each other by a lock, and a checkpoint is refused while a
marked boundary is not captured, as now. The gate opens where the upload ends, not when the
actor next looks.

This part is useful alone. In a `batched` class it takes the longest event out of the loss
bound: `2r` in place of `2r + e` (ADR 0034, section 3).

#### As built

For `batched` classes, encrypted ones included (a segment is sealed where it is captured, which needs
neither the connection nor the mailbox). Nothing to set, no new mode, no stored form, no change of an
interface. `strict` and `peer-held` classes never reach this code.

- **The task that waited for a segment takes the next one.** When the segment lands, and the bucket has
  it, the task claims the outcome, moves the acknowledged head in memory, plans the boundaries marked
  since, reserves their room in the node's budget and puts the next segment in flight. That is one step
  under the replica's lock, and nothing in it waits. Then, with no lock of the replica, on a blocking
  thread, it reads the frames, encodes, seals and starts the upload.
- **It acknowledges nothing.** The sidecar and the waiters of a flush stay with the mailbox, which finds
  the sidecar due at its next step, as after an apply that was cut. A wait of the mailbox is ready at once while a
  sidecar is due, and a flush with nothing to wait for writes it before it answers. So a barrier waits as before, and a
  hold that ended can leave a PUT under way, as before, but nobody who records it.
- **What it cannot take at once, it leaves to the mailbox,** which captures as before: no room in the
  budget now, a periodic snapshot due (it starts at an idle uploader), the connection at work on the
  capture, a boundary the replica was not told of yet, a failed or abandoned segment.
- **The sums are not the task's own.** The text above says the task keeps them. In the code the capture
  (the position in the log, the page sums, the marks) is one object behind one lock, shared by the
  connection and the task's reader. The connection still scans and marks; the reader only plans and
  captures marked boundaries, so it never reads a frame above one, nor an open or rolled back
  transaction. What is committed is decided at the mark, by the connection, from its wal-index header
  (ADR 0034, section 3, amended): the reader has no connection and takes only marked prefixes.
- **The event's end looks at the database first, then at the replica.** The task puts a segment in
  flight, under the replica's lock, before it takes its events out of the database's marks. So an
  event the first look no longer finds marked is in flight or acknowledged at the second, and an event
  over the cap is waited for whichever of the two captured it.
- **A hold that is given up waits for no capture.** Whether commits follow the last mark is asked
  without waiting for the task's read; while it reads, the answer is "cannot tell", counted as one
  event more. The count of events not acknowledged is kept beside the marks and read without the
  replica's lock.
- **The checkpoint** holds that lock from its look for uncaptured commits to the new log, and so does
  the close of the database under a hold that lives; once the hold is over the close does not wait.
  It is refused while any commit is not captured, marked or not: stricter
  than the sentence above, and as before. After its reads a capture checks that the log is still the
  one that was marked.
- **A reader is of one hold.** It captures nothing once the hold's token is dropped (which every end of
  a hold does first), batched capture ended at a barrier, the capture started again or the database
  closed. A hold that ends while a capture reads gets an error from it, and nothing is uploaded.

**What the bound is now.** A write of an event that has ended, or that flushed, goes up when the
segment in flight lands: `2r`, whatever runs then. Measured on two nodes with uploads of 300 ms and a
5 s event behind the write: 5.3 s before, 0.61 s after
(`a_write_behind_a_long_event_goes_up_within_two_uploads`). A commit of an event that still runs is not
marked before its end, so it waits for that end as before: marks where an answer is set come with the
next step. Where the task leaves a capture to the mailbox, the bound is the one of before.

### 5. Bounds

- The rules for starting an event stay (ADR 0034, section 3): 500 ms of age, one full
  segment, the node's budget.
- Held answers: 1,024 and 4 MiB for an actor, 64 MiB for a process. Without room the event
  waits at its end. So a slow bucket ends in the queue, as today, and not in memory.
  **Amended 2027-01-01:** the next event waits before it starts, and these are
  [a bound](#amendment-of-2027-01-01-room-for-held-answers).
- A body has 1 MiB in the gate. After that the guest waits in its write.
  **Amended, as built.** This is checked with a real component: the host reads no further, the runtime gives the guest
  no more room, and the gate never holds the whole body. A guest that waits in its write does not end its event, so
  the mailbox captures nothing meanwhile. Two things follow. The task that carries the answer asks for the capture
  itself while a body stands full: what is marked goes up without the mailbox, a periodic snapshot being due or not,
  and as soon as the node's budget has room. And a body that stands full behind an open transaction can never go: no
  boundary can be marked before the commit, and the commit cannot come while the guest waits. It is refused at once.
  The guest's write fails, and the caller gets the host's error for an event that failed, which says "commit before
  you stream" in the node's log and to an actor that called; if the head had left, the body breaks off. The wait in
  the write counts against the event's wall, as any wait of the guest does.
- A held answer has no clock of its own. It ends with its upload, or with the one after it: at
  most two budgets of 21 s, for segments within the cap. A forward and a call give up earlier, after 30 s, and say
  "unknown", as today.

## What must hold

| | The rule | What breaks without it |
| --- | --- | --- |
| G1 | Nothing leaves before its position is durable. Reads too. | A reader acts on a value that the next owner never had |
| G2 | Only an upload that ended while the hold was valid opens the gate | A late upload is on no chain, and its writer was told "saved" |
| G3 | Each held answer is settled once: sent, or failed | A caller waits for ever, or is told both |
| G4 | A hold ends before its release is sent: it can acknowledge nothing more, so its gate opens no further. Then the gate closes, and what is still held fails. At a lapse the lease's own task sends the release before the actor closes its gate. That is harmless. | The next owner serves while the old one acknowledges |
| G5 | A held answer belongs to the hold it ran under, never to the actor | After a hold is taken again on the same node, the new one's upload frees the old one's answer |
| G6 | An event that asks another actor flushes first | See "Two actors that wait for each other" |
| G7 | Once guest code ran in the hold, a failed answer is "unknown", never "not run". Before that, a hold whose record write of G8 failed has run nothing, and says "not run". | A peer runs the write a second time |
| G8 | What was restored counts as durable once no earlier hold can change it | A reader is told of a commit that a late upload of a hold in between then takes away |
| G9 | The pieces of one body leave in order, and it breaks off after those that may still go | A caller gets a body with a hole, or loses a piece that was durable |

**A hold is lost with several answers held.** All that is above the last acknowledged position
fails with one reason. What is at or below it goes out, also if the hold is gone by then: its
write is in the bucket, and the next owner has it. An upload that ends after the hold did may
be in the history all the same. Its callers were told "unknown", which is true.

**A read that is sent late is still right.** Its caller was waiting the whole time. So the
read counts at the moment when its segment became durable, and the hold was valid then.

**Two actors that wait for each other.** A calls B. B's answer is held. B's next event calls
A, which waits for B's answer, and cannot run it. Without G6 both stand still until a
deadline. With it, B's event flushes before its call: that makes the held answer durable, and
A goes on. A strict class has no such wait, so this is the one new kind of standstill to look
for. The capture that does not wait for the event (section 4) prevents it a second time: the upload task frees B's answer
while B's event waits. So G6 is needed for G1, and this standstill needs both rules broken.

| What happens | What becomes of the held answers |
| --- | --- |
| **Sleep, drain, move, a change of mode, a restore of one actor** | The hold flushes to its barrier first (ADR 0034, section 6). All go out, then it is released. A drain or a move that finds the bucket slow answers "busy" after 20 s and tries again. |
| **A clean stop** | The same within its 10 s. What is left then fails as "unknown". |
| **A cut event** (its wall, a trap) | Its commits stay, as today, and are uploaded. Its own answer is an error, held for them. Earlier and later answers are not touched. |
| **A failed upload** | Every answer above it fails, the running event is cut, no queued event starts on that state |
| **`delete-self`** | The answer waits for the reset, not for the event's end. Today it goes out before the delete is recorded. |
| **`delete-self-durable`, an operator's delete** | A flush, then the reset, as now |
| **The app is deleted** | All fail |
| **The caller leaves** | Its answer is dropped. The write stays. |
| **The process dies** | Every connection closes. The callers know nothing, and no caller was told "saved" for a write that is lost. |

**An alarm** that was set by a write not yet durable may fire on this node. Its event runs,
and all that it sends waits for a position above that write. So nobody sees it. In a `batched`
class it could be seen (ADR 0034, section 12).

**A queue, a workflow, a scheduled job** speak by answers and calls. They need nothing of
their own: a lease or a receipt is an answer, a push is a call. The events of a workflow call
out, and gain nothing.

**A witness** is not used by a gated class.

### Beside 0.26

- **No stored form of the history changes.** Keys, segments, snapshots, the ownership record,
  the alarm index and the sidecar are those of a batched class: one segment, one number,
  several commits. A node of 0.5 or later restores it. The gate is memory of one hold. It has
  nothing to say to the next owner: what was held and is not in the bucket was never
  promised.
- **The version's manifest changes,** only for a version with such a class. A node of 0.26 does
  not know `gated`. If it took the class for strict, it would run it safely, but it refuses a
  line it does not know. So: a new manifest number, and a new word, `gated`, on the node's
  lease. A deploy is refused while a live node does not say it, as for `peer-held`.
- **A node of 0.26 in front** of a gated actor forwards, and sees an answer that takes longer.
- **Going back:** an app rollback to a version without the class's `gated`, or a deploy that gives the class another
  mode, both on nodes of 0.31. **Amended:** the nodes do not go back. The deploy of a gated class needs the app's floor
  at 0.31, and no older node starts under that floor.
- **Amended: the records must carry a head.** A hold gates only in an app that goes by its ownership records
  ([as built](#as-built-the-mode-and-the-gate)). In an app that writes version 1 every hold would run strict,
  where the answer to a plain write does not wait. So the deploy is refused there, and says to run
  `wasmkeep app format --enable`, as for `peer-held`; a setting that cannot be read refuses too.
- **Not in the first step:** a component of WASI 0.3. Its answer takes another path in the
  host. The deploy refuses it.

## Against the records it touches

### ADR 0007

| It says | Here |
| --- | --- |
| A segment is durable only if its upload completed while the grant was valid | The same, word for word. It is what opens the gate. |
| "`exec-durable` waits for that" | **Changed:** the answer waits. The call does not. |
| An upload that completes too late is reported as a failure | To every answer that it covers, not to one |
| Each segment names its parent, one after the other | The same: one in flight |
| A node releases only after its last upload completed and with nothing left to acknowledge | Gets a second half: and with nothing left in the gate (G4) |
| The restore, its checksums, the snapshots | Not touched |

### ADR 0034

| Section | Here |
| --- | --- |
| 1. Modes | A fourth. `strict` stays the default, and its code is not touched. A change of mode waits for a barrier in both directions, since `exec-durable` means another thing after it. |
| 2. "Capture when the uploader is idle", in the mailbox | **Changed:** by the upload task ([section 4](#4-a-capture-does-not-wait-for-the-running-event)) |
| 2. A capture is never cut half-way | More important than before. One step, on the task. |
| 3. The event-start rule | The same, and the bounds of the gate. **The loss bound no longer speaks of acknowledged writes:** none is lost. |
| 4. `exec-durable` is `exec` plus `flush` | **Changed:** `exec`, and a boundary. `flush` as it is. |
| 5. Two positions | The gate asks the acknowledged one only |
| 6. Barriers | The same table. Each `Flushed` finds an empty gate, each `GaveUp` closes it. |
| 7. Snapshots and resets | Not touched. The snapshot off the mailbox comes with it, where `strict` still waits for one in 64 writes. |
| 8. "An answer already set cannot be recalled" | **No longer true,** and that is the point. The places that ask the failure flag today are the list of places that must flush. The file functions do not ask it, and must be added. |
| 9. Alarms | The entry is written before its segment. **Amended 2026-12-31:** the alarm is named before each boundary that the hold marks inside an event, as before a flush ([ADR 0009](0009-alarms-in-a-cluster.md), amendment of 2026-12-31). |
| 10. The clean stop | The same deadline. A new count: answers that failed there. |
| 12. What becomes observable | Of its eight points three stay: a stalled bucket fails many events at once, a write that failed may be kept all the same, and the history has fewer positions |

### ADR 0046

| It says | Here |
| --- | --- |
| The acknowledged head moves at the witness's answer | Not in a gated class: it has no witness |
| By class, never by call; no call silently means less | By class. The text of `exec-durable` changes, openly. |
| `storage.flush` still means the bucket | The same |
| At most 4 MiB and 2 s ahead of the bucket | Not needed. Nothing acknowledged is ahead of the bucket. |

### The steps of a sharded map

A shard class may be `gated`. The keeper and the directory gain nothing by it, and stay
strict. The steps are those of [the protocol page](../protocols/sharded-maps.md#a-change-step-by-step).

| Step | What it rests on | Here |
| --- | --- | --- |
| Who may serve | A shard decides by its own rows, in the event | The same. A refusal is an answer, and waits like one. A shard never says `moved` from a row that it can lose. |
| 1. `asked`, 2. grant | `flush`, then the call | The same: a real wait |
| 3. `copying` | "Nothing leaves the source that the bucket does not have. It flushes before each page." | The same. The write and its line in the list of changed keys are one transaction, so in one segment. |
| 4. `closed` | **The fence is in the bucket before the last page leaves** | `flush` waits for the bucket and not for the gate. It also frees every earlier answer. So each read and write that the source served is durable, and may be answered, before the target can open. |
| 5. Seal | The target's rows, number and seal are one transaction; the answer waits for the bucket | It is held. The target may take other requests meanwhile. |
| 6. `committed` | The keeper | Not a gated class |
| 7. `open` | The keeper is asked in the same event | That call flushes first. The first answers of the new range wait for "serving". |
| 8. `cleaning` | Deletes only on `200` to `open` | That `200` waited for the target's bucket |

One order needs a second look. The source answers a read of key K, and the answer is held. The
next event closes the range, the target opens, and a client writes K there. The old answer
must not appear after that write as if it were newer. It does not: the fence's `flush` covers
the read's position, so the read was free to go before the last page left. If the network
brings it late, its caller was waiting all along, and the read counts before the write.

**A key's version.** A later event may see a version that is not durable. It cannot tell
anybody. If the hold is lost, the version is given again, and nobody knew the first one.

## The smallest first step

1. **The capture leaves the mailbox** ([section 4](#4-a-capture-does-not-wait-for-the-running-event)),
   for `batched` classes. No new mode, nothing to ask for. Useful alone. **Built,** [as written there](#as-built).
2. **`gated`, with answers held and nothing else.** All other ways out flush in place. This is
   the first step that answers the issue. A shard of a key-value store, a counter, a ledger
   and a queue that is polled only answer, and get all of it. A room gets nothing yet.

Later, each alone: messages to sockets in the gate, in order with the answers; WASI 0.3; the
witness.

**It is opt-in, per class,** and marked as a preview until a kill test with it lost nothing.
It is not a candidate for the default soon: an event that calls out in each run gains nothing,
and the guest's `ok` changes its meaning.

**The first thing to try was a mark in the log when the guest sets its answer,** since that function belongs to the WASI library. It was
tried on the server's code, and works. The host links its own `[static]response-outparam.set` over the library's, marks the boundary
there, and hands the answer on. A guest built for an older 0.2 release gets it too. An answer set between two commits of one event got
the position between them. The mark took some tenths of a millisecond at most in a debug build, and the cluster tests that were run passed with it in place.
One case is left, an answer set inside a transaction: section 1 has the rule for it.

## As built: the mode and the gate

Built on 2026-12-30, for classes whose component is of WASI 0.2. Where the text above was silent or turned out wrong, the
safe side was taken, and it is said here (**amended**).

**The name.** `writes = "gated"` in the project file, `--writes CLASS=gated` at a deploy and at `serve`. A version with
such a class is a manifest 12 (`writes <class> gated`), from 0.31: refused below that floor, and while a live node does not
say the word `gated`, which a node says from 0.31 on (0.30 shipped without the mode, so a node of 0.30 blocks such a
deploy). With jobs it needs what manifest 11 needs too. A component of WASI 0.3
is refused in such a class by the deploy; given to a node itself (`serve --actor`) it runs strict, and the node says so.

**The gate** is the replica's, so one hold's (G5). It keeps the boundaries of the hold and what the bucket has of them.

- *Where it opens.* The upload task opens it with the outcome that it records, when the PUT ended while the hold was
  valid (G2). **Amended:** not when the sidecar is written, which waits for the mailbox: the sidecar says what the local
  file is, and no answer rests on it. What the mailbox acknowledges itself (a flush, a snapshot) opens it as well.
- *Positions.* The gate knows the last boundary, and whether the guest's database may hold more than that boundary
  covers. **Amended:** it may after *any* statement of the guest, a `query` too (a statement given to it may write), and
  after `set-alarm` and `clear-alarm`. What the host takes from the guest then has the next boundary as its position, as
  section 1 says for an open transaction. So the rule does not rest on knowing which statement committed.
- *Boundaries inside an event:* where the guest sets its answer (the host links its own `response-outparam.set` over the
  library's), at `exec-durable`, and after each statement once the answer is set, unless a transaction is open. Each
  starts its upload at once if none is under way. Without the host's own function an answer would still be held, until
  the event's end.
- *What was restored* (G8). **Amended:** a hold gates only if it found that its app goes by its ownership records
  ([ADR 0068](0068-which-history-is-an-actors.md), section 6). Then what it restored is settled, or the activation wrote
  the record once more before any guest code, and the gate opens to it at the first event. A hold that did not find so
  cannot tell when a restored row may be told: it runs **strict** for as long as it lives, and says so in the log.
  `exec-durable` waits for its own upload there. The answer to a plain write does not wait, so the caller gets less than
  the mode promises: a deploy is refused in an app whose records are of version 1. What is left is the moment after the
  records' format was enabled, until every live node goes by them.
- *When nothing more opens:* the hold ended (its gate shuts before the release is sent, G4), an upload failed, the
  capture started again before the boundary was acknowledged, or the lease ran out. A wait looks at the lease four times
  a second, since a hold that lapsed with nothing in flight has no upload left to fail. What the bucket has still goes.

**The answers.** A task of its own carries each answer from the event to its caller: the head, then each frame, each
once the gate is open to its position, in order (G9). The caller's sender is used once (G3).

- The body is read on while its head waits, up to 1 MiB. A frame's position is taken when it is read, which is at or after
  the moment when the guest wrote it.
- **Amended:** an error that the guest sets in place of a response is held like a head. So is the host's answer for an
  event that ran and set none (a trap, a cut): it waits for the event's last boundary. What the host answers before guest
  code ran goes at once.
- A failed answer is the host's `503` with `x-wasmkeep-outcome: unknown` (G7). A body that had begun breaks off after
  the frames that went.
- The bounds of section 5: [room for held answers](#as-built-the-room).

**`exec-durable`** commits, marks a boundary and starts its upload. `flush` is not changed. **A change of mode** between
`batched` and `gated` waits for a flushed barrier, as one to `strict` does. A flush that does not end within one upload's
time leaves the old mode for that event, and the next event tries again. *Amended 2027-01-01:* into `gated` that event is
not run (`503`, to be sent again): the old mode would tell of a plain write that this one holds back. And a hold that
acknowledges on a witness ([ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)) is let go between two events once its class is of another
mode, as section 7 of [ADR 0068](0068-which-history-is-an-actors.md) lets go of a hold without a head. Before, it kept its
mode until it ended, which for a busy actor may be never.

**Measured,** on two nodes in one process with 100 ms added to each upload, eight writers (`exec-durable`) and four
readers of one actor, each sending its next request when it has its answer, for four seconds
(`measure_strict_against_gated`, a debug build): `strict` 11.2 writes a second, each after 824 ms at the median, and 5.2
reads a second, each after 824 ms. `gated` 40.2 writes a second, each after 203 ms, and 22.2 reads a second, each after
203 ms. The table of "What it gives" says 40 writes a second and 200 ms for eight callers at 100 ms.

## As built: the other ways out

Built on 2026-12-30. Every way out but the answer waits in place: the event stands until the bucket has every commit
of the actor, and then the call goes on (`ActorHost::leaving`, a flush as `storage.flush` does it).

**The closed list** is one table, `wasmkeep_wit::ways_out::TABLE`. It names each function that the `actor` world imports
and gives it one of five words. A test reads the world and fails for a function that the table does not have, and for a
row that names nothing. Only an interface of WASI may be given as a whole; its functions are fixed by its version.

| Word | What the host does | Which |
| --- | --- | --- |
| inside | Nothing | `exec`, `exec-durable`, `query`, `flush`, both deletes, the alarms, `self-address`, `websockets.connections`, `env.get`, `webhook.verify`; of WASI the clocks, random numbers, `wasi:io`, and all of `wasi:http/types` but the two below |
| log | Goes out at once | `wasi:cli/stdout` and `stderr` |
| held | The gate | `response-outparam.set` |
| leaves | A flush in front | Every other function of the host's own interfaces: calls, sockets, `http-stream`, files, each connector; `wasi:http/outgoing-handler.handle` |
| leaves and stays open | A flush in front; then each commit is flushed before the guest runs on, until it is closed | `outgoing-request.body` of `wasi:http` |

A second test calls each function of the last two rows on a gated host inside an open transaction, and fails if one goes
on, or is refused under another name than its own. So a function that is added to the waiting side and does not ask is
found. Tests on two nodes show the three functions of WASI HTTP that the host links over the library's (`handle`,
`outgoing-request.body`, `outgoing-body.finish`): without them a request arrives before its write is in the bucket.

- **Amended: what reads, waits too.** `blobs.get`, a `query` of a connector, `http-stream.read`: none is on the short
  list of section 2, and what an actor asks for can say what it wrote. After a call that waited, the next one waits for
  nothing if nothing was committed in between.
- **Amended: a way out inside an open transaction ends the event.** No boundary can be marked there, so the commits
  before the transaction cannot be flushed, and nothing may leave. The guest traps before anything was sent. The text
  names the call and says "Commit or roll back before you call out." An actor that called reads it in its `call-error`;
  a client outside gets the host's answer for an event that failed, and the node's log has the text. A class that came
  from `batched` meets this at run time only, so the guide says it where the mode is described.
- **Amended: a flush that fails ends the event** the same way, with "the writes before it are not durable". Nothing
  was sent.
- **Amended: the one thing that stays open.** The body of a request of the guest's own is written through
  `wasi:io/streams`, which waits for nothing. From `outgoing-request.body` until `outgoing-body.finish`, each statement
  of the guest is followed by a flush in place, so no piece of the body can speak of a commit that the bucket does not
  have. A statement that leaves a transaction open meanwhile ends the event: finish the body first, or commit before
  taking it. A body that is dropped without `finish` stays counted until its instance goes. A request whose body is
  finished costs nothing more: the commits after it wait for nobody.
- **Not open:** an upload of a file is staged and seen by nobody before `finish`, which waits. Each call on a
  transaction of a connector waits itself. The body of `http-stream.open` is whole in the call.
- **Amended: the outcome of `on-websocket-open`** is told once the bucket has what the event wrote, and the actor waits
  for that after the event. If the hold is lost meanwhile the client is refused, and may try again.
- **Dropping** a transaction, an upload or a body does not wait. It takes back, and carries nothing that the actor
  read.
- **Beside the world.** The host links more of WASI than the world names (`wasi:filesystem` without a directory,
  `wasi:sockets` with every connection refused). Those are not in the table. The test goes by the world.
- **Host jobs that answer from the local database:** [checked by name below](#as-built-what-the-host-does-by-itself).

## As built: what the host does by itself

Checked on 2026-12-31. The gate and the flush in front of a call hold what the *guest* sends. This is what the host says
of an actor without the guest asking, and what it does for a gated class. The rule: an operator's own look may lack the
last writes, and its page says so; what a caller or another actor sees waits.

| What | Where it reads | For a gated class |
| --- | --- | --- |
| `inspect`, and its SQL page | The bucket: the CLI serves the page itself and exports from the history. A node serves no SQL page | Never ahead of the bucket. It can lack what a node still holds: the page and the guide say "not yet in the bucket" |
| The change feed | The bucket's history | The same: a row reaches the feed once the bucket has it |
| `actor sql`, `export`, `history`, `where`, `copies` | The bucket; `copies --data-dir` also the names and sizes of files on that machine, no rows | The same |
| What the owner tells another node of an actor | A move flushes first, then releases; the answer to a take says held, holder or no such actor. Owner tails and the witness's log exist only for `peer-held` | Nothing of the database leaves for another node. A gated tenure names no witness |
| The time of an alarm, handed to the node that holds the actor | The node's memory, for an actor it does not hold | The receiver restores from the bucket and fires only an alarm that is committed there. No row is told |
| The scheduler's job state | The database of the platform's own class, through an event of it (`job_command`) | That class always runs `strict`, whatever the app's classes say |
| A sharded map's keeper, answering for its members | Guest code of the SDK, through `actors.call`; `check` and `repair` asked through the bucket are events too | Each call is flushed in front, and each answer is held |
| A broadcast that another event started | `websockets.send` of the guest is the only origin of data on a socket, also for a socket whose client is on another node; the relay copies bytes | Flushed in front, as every `send`. The host adds pings and closes with fixed words |
| The outcome of an operator's restore or delete | After the hold flushed, or after the fence is written | Waits already |
| Whether an actor exists (access rule `existing`) | The local file, or a hold | A "yes" leads to an event, whose answer is held. A "no" is the host's own |
| Metrics, usage, the node's log | Counters, sizes, and what the guest prints | Go out at once (the word `log` of the table above) |

Two things were found that told too early, and are mended:

- **Amended: the close of the sockets at `delete-self`.** In a class that is not open, the host closes the actor's
  sockets with "actor deleted". It did so when the event ended, before the reset was in the bucket: a delete that then
  failed had been told. Under a gated hold the close is sent once the reset is recorded. `delete-self-durable` and an
  operator's delete record first already.
- **Amended: a failed `on-init`.** What `on-init` says of its failure can come from rows that it wrote, and an actor
  that called reads those words. They went out before the answer's carrier existed. Under a gated hold they are held as
  an error that the guest sets. A client outside reads only "actor error", and waits as well. A start that fails in
  the host before guest code ran is told at once, as before. A socket whose open meets a failed `on-init` is refused
  without its words, and the refusal waits at the gate when `on-init` ran, so that it tells no more than under
  `strict`.

Four more were found by a strict reading of the built code, and are mended:

- **Amended: the wait for the outcome of a socket's open.** It stood in the mailbox, outside any event, and captured
  nothing. When the boundary had been left to the mailbox (a periodic snapshot due, no room in the node's budget),
  nobody captured it and the actor stood still. The wait now captures while it waits, as the wait for room at the gate
  does, and ends at a clean stop's deadline. The refusal after a failed `on-init` waits the same way; the mailbox has no other wait on the gate outside an event.
- **Amended: a socket that was accepted and then cannot be told.** The guest accepted the socket, and the wait for its
  write failed, so the client is refused. The actor then gets the close event of a socket that broke (code 1006), and
  can clean its member row. When this node can no longer run the actor, the socket is in no node's list, and the next
  owner cleans the row as it does after a crash.
- **Amended: start functions.** A component's start functions run when the instance is made, before the first event's
  context. The host had no gate then, and a call out went at once. A hold can have commits that are not uploaded at
  that moment, when the instance before trapped. Under a gated hold the database captures as the hold's does, and the
  gate is in place, before the instance is made: a start function's call out waits for the bucket, with what it wrote
  itself. When one traps or is cut, its text can come from rows, so the caller is answered as for an event that ran: once
  the bucket has what was committed, and with "unknown" if the hold was given up, never "not run".
- **Amended: a body over its room.** See section 5.

## As built: how a hold ends

Built on 2026-12-31. Each line of the table under "What must hold" has a test on two nodes
(`tests/cluster/gated_ends.rs`).

| What happens | As built | Its test |
| --- | --- | --- |
| Sleep, drain, move | The barrier of a batched hold, not changed: all answers go out, then the hold is let go | One each |
| A change of mode | The same barrier, then the hold runs the new mode without a gate | One: a version that makes the class strict is applied to a node with an answer held. And one on a node's state (`gate_tests`) |
| A restore of one actor | The same barrier: every held answer goes out, then the state is replaced. What those answers said is then gone, as the operator asked | One |
| A clean stop | All go out within the stop. Behind a bucket that is too slow, what is left fails as "unknown" | Two |
| A cut event | Its commit stays and goes up; the host's answer for it waits for that | A trap after a write |
| A failed upload | Every answer above it is "unknown" | `gated.rs` |
| `delete-self` | **Amended:** what the event answers *after it asked for the delete* waits until the reset is in the bucket, and so does the close of its sockets. An answer that was set before speaks of no delete, and may be gone. | Two |
| A failed `on-init` | **Amended:** its words wait for what it wrote | One |
| `delete-self-durable` | A flush, then the reset, in the call | One |
| The app is deleted | The holds end, and each gate shuts with its hold: what is held is not told as the guest answered | One |
| The caller leaves | Its answer is dropped, the write stays | One |
| The process dies | No caller is told "saved" for a write that is lost | A node that is cut off and stopped with its upload lost on the way: a test cannot kill its own process |
| The lease is lost | All that is held fails as "unknown" within the lease's time; the node that takes over never had it | One |

A forward hands the owner's "unknown" on as it is. An actor that called reads the `503` and never "not run" (G7).
`flush` waits for the bucket and no other event runs meanwhile; what was held before it is free when it returns.

**What it shows.** `wasmkeep_gated_answers` and `wasmkeep_gated_answer_bytes` (held on the node now),
`wasmkeep_gated_answer_wait_seconds` (how long an answer waited before it was told), and
`wasmkeep_gated_answers_unknown_total` by `reason`: `hold_ended`, `upload_failed`, `lease_lost`, `capture_restarted`.
A body that breaks off is counted with them.

## What a user of the mode must know

The code does not hold these for the app:

- **`ok` from `exec-durable` no longer means "in the bucket".** It means committed here, and told to nobody before it
  is durable. Code that hands a row to somebody by a way that the host does not see must call `flush` first.
- **A line in the log goes out at once.** A log, a trace or a metric of the guest can name a write that is then lost.
- **Commit before calling out.** A call, a request, a message, a file or a connector inside an open transaction ends the
  event. So does a transaction that is opened while the body of a request of the app's own is still open.
- **An answer that fails is "unknown", not "not run".** A caller that sends the write again must make it safe to run
  twice, as after any `503` of an owner that ran.
- **An answer set before `delete-self`** in the same event may be out before the delete is recorded.
- **Commit before streaming a large answer.** A body that reaches 1 MiB while its answer waits for a transaction that
  is still open is refused: the caller gets an error, or a body that breaks off.
- **Calling out costs a round trip to the bucket** each time something was committed since the last one. An event that
  calls out in each run gains nothing over `strict`.
- **Time and order outside the actor.** What is read from a clock, or decided by a random number, is not held back:
  only what leaves is. Two answers of one actor leave in the order of their positions, not of their events' ends.
- **An operator's look reads the bucket.** `inspect`, `actor sql`, the change feed and a backup show the actor as the
  bucket has it, and lack for a moment what a node has committed and not uploaded yet.
- **A component of WASI 0.3** is refused in such a class.

## The model, before the code

**The model is a model of the gate. It does not run the gate that is built.** `sim/tests/madsim_gated.rs` has its own
gate, its own upload task and its own order of a hold's end, written from this record; the server's `replica/gate.rs`,
the task that carries an answer and the host's calls are not linked into it. A green simulation says that the design
holds under the orders it tries. It says nothing of whether the built code follows the design: that is what the tests
on the real code are for (the replica, the actor's state, the host's calls, and two nodes).

It is written: `sim/tests/madsim_gated.rs`, on three nodes and two actors. It calls the server's code for the node lease and its fences,
the acknowledgement under a hold's cell, the choice of what a restore reads, the keys and the alarm entries. The gate, the upload task that
captures and the order of a hold's end are written in the model, because the server had none. When they are built, the model has to call them.
(The upload task's capture is built now, and the model cannot call it: the simulations link the cluster crate only, and the capture is
file reads of SQLite's log under the server's own runtime. It is tested on the real code instead, in the storage, the replica, the
actor's state and on two nodes.)
It has no snapshots, no frames of the log, no checkpoint and no transaction inside an event. The SDK's sharded map model also runs with `gated` shards, a strict keeper and a strict directory.

At 20,000 seeds (release build, 2026-12-29) the five checks held and every order below occurred. Each broken rule was found within the first 18 seeds.
The one for G8 was not found in 150 seeds by chance, so its three late uploads are aimed.

### What the model changed

- **A restored history can still be taken back** (G8). Three holds in a row upload late. The third one restores what the first one left, and answers a
  read of it. Then the upload of the second one lands. It is of a later hold, so the next restore takes it, and what was read is gone. ADR 0007
  speaks of acknowledged writes, and none is lost here: the first writer was told "unknown". But somebody was told.
  The server has the rule already for a delete and for the alarm index, as a fence. In the model here it is a row of the hold's own, with an upload. [ADR 0068](0068-which-history-is-an-actors.md) makes it a write of the
  record, and has the orders that broke the row.
- **G4 was too strong.** At a lapse the release goes out before the gate closes, and nothing breaks. What must not happen is that the
  hold goes on until its release was answered.
- **The standstill of two actors** needs two broken rules, not one (above).
- **A body needs an order** (G9). Each piece with its own position and its own wait could leave before the one in front of it.
- A read that ran while nothing was uncaptured goes out with the segment in flight. No check objected.


### What it checks

`sim/tests/support/batched.rs` has the commits, captures, uploads, late uploads, barriers,
snapshots and resets. It says itself that it has no effects. So `madsim_gated.rs` is a model
of its own, with callers that read and write, answers with a position, a second actor that is
called, and a watcher that keeps all that anybody was told.

**What it checks,** on every seed:

1. All that a caller or another actor was told is in the last restored history.
2. The reads and writes of an actor have one order that fits when each was asked and
   answered, across owners.
3. Each answer is settled once, and within the bound of its uploads, whatever event runs.
4. On a clean end with a healthy bucket no answer is "unknown".
5. After a deadline no two actors wait for each other that would not in a strict class.

**The orders that it must reach.** The run fails if one of them did not occur:

- an upload that ends just before the hold does, just after, and at the same step, with one
  answer held and with several, below and above it;
- a hold lost and taken again on the same node, with an old upload still on its way;
- a read between two commits of others, with both in one segment, and in two;
- a long event that runs while the segment before it lands;
- an answer that is set, with commits after it in the same event, and a body that goes on;
- a cut at every step of a capture, an upload and a settlement;
- a delete, a move and a stop, each with a full gate; a stop past its deadline;
- A calls B, and B's next event calls A;
- an alarm that fires before its setting is durable, and an event of it that calls out;
- three holds in a row whose uploads all land late (added for G8).

**Each of these faults must be caught:**

| The fault | It breaks |
| --- | --- |
| An answer sent at its commit | 1 |
| Reads not held | 1 |
| The gate opened by the captured position, or by an upload that came late | 1 |
| A call made without a flush | 1 |
| A frame of the body sent at the position of its head | 1 |
| `exec-durable`'s meaning given to `flush` | 1 |
| A gate that belongs to the actor and not to the hold | 1 |
| The hold goes on until its release was answered | 2 |
| Answers that wait for the actor's next event to be settled | 3 |
| `delete-self` answered before its reset | 1 |
| *Added:* what was restored taken for durable | 1 |
| *Added:* a capture that waits for the running event | 3 |
| *Added:* the same, and a call without a flush | 5 |
| *Added:* a failed answer said to have not run | A write runs twice |

The run also shows that one order does no harm: a gate that closes only after the release (G4).

**The sharded map has a model of its own** in the SDK. Its database makes `exec_durable` wait
for the bucket. It gets a fourth kind, where that call does not and answers are held, and runs
all its orders with it. An answer told too early and a call without its flush are caught there.
The fence without its own `flush` is not, and cannot be: the source flushes again before the
last page leaves (`last`, then `send_delta`), as before every page, and the host flushes in front of
the call (G6). So the fence is in the bucket before the last page leaves with or without it. The
model runs the split with that `flush` left out, and again with kills of the source, and every check holds.
It stays in the code: the step then says by itself what the table above says of it.

Then on the real code: the capture beside a writing connection, with a kill at each point; the
closed list; a cluster test for each line of the table of ends; the golden trace of a strict
class, unchanged; and the two-hour kill test with a gated class.

## What it costs

An estimate, in lines with their tests:

| Part | Lines | Risk |
| --- | --- | --- |
| The model: written. The map's fourth kind: written | about 2,300, and about 300 | None: no product code |
| The capture leaves the mailbox | about 700 | **High.** It is the one place where a mistake loses data of `batched` classes that exist. |
| The gate, the flush in front of each way out | about 1,300 | **High** |
| The mode: project file, manifest, word, refusals | about 500 | Low: done twice before |
| Cluster tests, the kill test, the guide | about 1,200 | |

Two adversarial reviews: one for the capture, one for the gate.

**0.27 should not wait for it.** The theme of 0.27 is encrypting the files of apps that exist.
That work rewrites data, and wants the reviews and the long tests for itself. This record's
risky parts touch every write of a class, and would go through the same tests at the same
time. So:

- **0.27:** this record, and the model. Neither changes a program that runs.
- **0.28 at the earliest:** the capture, then `gated` as a preview.

What an app can do until then is written down and measured
([hot actors](../build/hot-actors.md#send-several-changes-at-once)): send what is
ready in one request, queue in the client (five times the writes with ten writers), or use
more shards.

## Alternatives

- **Both ways at once.** Two changes of what an acknowledgement rests on, in one release.
- **Hold only the answers of writes.** A read then shows a value that can be lost. This is what
  `batched` does already.
- **Let reads run beside the queue,** on the last durable state. A caller would not see its own
  write of a moment ago if another caller sent it on. And the host cannot tell a read before it
  ran.
- **Several segments in flight.** Rejected in ADR 0034: a hole in the history could be a lost
  upload or a fault.
- **A new call,** `exec-held`, in place of a mode. Every SDK and pattern would need it, and one
  event that forgets it shows what others hold.
- **Several events at once inside an actor,** each waiting in its own `exec-durable`. An actor
  runs one event at a time. That is what makes it simple to write.
- **Change `strict` itself.** `exec-durable` would mean another thing in every class that
  exists.

## Consequences, if built

- A busy actor with many callers writes as fast as it can compute, up to a megabyte for each
  round trip, and every answer is as safe as before.
- A read of a busy actor waits for two uploads at most, not for all writes ahead of it.
- Fewer uploads: one for each round trip, not one for each write.
- One failed upload fails several callers with "unknown", where it failed one. Their retries
  need [an identity](../build/what-saved-means.md#make-retries-safe), as before.
- The guest no longer learns that its write failed. What it did about that in the same event is
  gone.
- A log line can name a write that is lost.
- One more mode to explain, and to test in every change of the write path.

## Open

- A read of a strict class needs G8 too: nothing holds it back after a restore, and it was shown on nodes. ADR 0068 is for every class.
- Whether an event that wrote nothing and sent nothing may fail as "not run", so that a peer can
  try it again.
- The bounds of section 5. They are guesses until a run.

## Amendment of 2027-01-01: room for held answers

Built ([as built](#as-built-the-room)). It replaces the second bullet of [section 5](#5-bounds), and the sentence on
these bounds under "As built: the mode and the gate".

### What was so before

"Today", here and in the tables below, is before this amendment was built. Section 5 says 1,024 answers and 4 MiB for an actor, 64 MiB for a process. As built these are looked at **after** an
answer is there: at the end of an event, the actor's next event waits while one of them is reached. So they say when to stop adding, not how much can be held.

| What is held | Counted today | Where |
| --- | --- | --- |
| The head: header names and values, and 256 bytes | Yes, from the moment the carrier has it until the caller's side has it | `actor/gated.rs` |
| A frame of the body that waits for the bucket | Yes. The body is read on while less than 1 MiB waits, so it can pass 1 MiB by a frame of 32 KiB | `actor/gated.rs`, `Pieces::may_read` |
| A frame that may go, and that the caller has not taken | **No**: it is taken off the count before it is handed over. One waits in the channel and one in the carrier's hand | `actor/gated.rs`, `Pieces::release` |
| The words of an error (the guest's error code, a trap, a cut) | **256 bytes, whatever their length.** The text of a guest's error code is the guest's | `actor/gated.rs`, `actor/state.rs` |
| The answer of an event that runs while a limit is reached | Yes, and nothing waits for it | `actor/uploads.rs` |
| The answer of an event that deletes its actor | Yes, and it does not wait at all (0.32.0) | `actor/uploads.rs` |
| What an actor that called has read of its callee's answer | No, and it is not the gate's: the call's own 16 MiB, in every mode | `actor/routing.rs` |

**The worst case today.** An actor runs one event at a time, so it adds one answer past a limit before it waits:
a head of 64 KiB, 1 MiB of body and one frame more, about 1.1 MiB. With `n` gated actors in memory the process
holds `64 MiB + n × 1.1 MiB`: about 1.1 GiB at the default of 1,000 (`--max-instances`). Two things are in no sum:
the words of errors, and frames that wait for a slow caller.

Two more things were found on the way. A caller that takes a body slowly keeps up to 1 MiB counted for as long as
it reads: the front cuts one that takes nothing for a minute, and never one that takes a little. And a body written
after `delete-self` that reaches 1 MiB stands until the event's time limit: its frames wait for the reset, which
comes after the event's end, which cannot come while the guest waits in its write.

### The ways compared

| Way | Bound for a process | An idle node pays | A busy node pays | What can stand still |
| --- | --- | --- | --- | --- |
| Room for the largest answer (1.1 MiB) before each event, the rest given back at its end | 64 MiB | Nothing | 58 gated events at once in a process | Callers that keep their room while their callees wait for some |
| **A small place before each event, which grows only if room is free** | **64 MiB** | **Nothing** | **One addition before an event, where it looks today** | **Nothing, with the order below** |
| At most `k` gated events at once, the limits as today | 64 MiB + `k` × 1.1 MiB: 134 MiB for 64 | Nothing | 64 events at once, whatever they answer. A long event keeps its turn for 30 s | Callers that keep their turn while their callees wait for one |
| Answers past the limit go to disk | 64 MiB of memory, and a bound for the disk that is still to be chosen | Nothing | A write and a read for each, sealing in an encrypted class, a sweep after a crash | The same as in memory, once the disk's room is full |
| `503` with `Retry-After` in place of a wait | None by itself: an event that ran cannot be refused (G7) | Nothing | An error at each slow upload, and the callers' retries on top | Nothing |

The disk moves the question and does not answer it. A refusal is right where it exists already: an actor's queue
answers `429` after 1,024 events. The other three differ in what a busy node pays, and the small place pays least.

### The rule

1. **Room is taken before what it is for.** The carrier takes nothing from the guest that it has no room for. Room
   is counted in the actor's gate (4 MiB, 1,024 answers) and in the process (64 MiB), in both or in neither.
2. **A place.** An event that can answer (a request, a call) takes 4 KiB before it starts: enough for a small
   answer, or for the host's words if it fails. Without room it waits there, in its actor's queue, before any of
   its code ran. Events that answer nobody (an alarm, a socket's message) take nothing. They wait only behind a request of the
   same actor that waits, since an actor runs its events in order.
3. **A head larger than its place** takes the difference if it is free. If not, the event gives its place back and
   waits for the whole head, in `response-outparam.set`.
4. **A frame of the body** is read only into room that the answer has, or that is free at that moment: 32 KiB at a
   time, so nothing passes 1 MiB either. Without it the guest waits in its write, as at 1 MiB, and the carrier asks
   for the capture as it does there.
5. **What is given back.** When the event ends, all but what the carrier holds. Then each piece's bytes when the
   caller's side has taken it. Everything when the caller leaves, the body breaks off or the hold ends.
6. **A call to another actor, and every other way out,** gives the place back after the flush in front. The event
   runs on without one and takes one again where it answers.
7. **Whoever waits for room holds none,** and room is given in the order it was asked for.
8. **A delete's reset waits for no room.** The wait of rule 2 belongs to the next event. Every step that lets held
   answers go (the mark, the capture, the reset) comes before it.
9. **A body that waits for what only the event's end can bring** (its own delete, as an open transaction today) is
   refused at once when its next frame finds no room or reaches 1 MiB.
10. **A caller has 30 s to take the next piece of a body that may go.** The time starts when a waiting frame may go,
    and starts again with each one that is taken. After it the body breaks off. That is an event's time limit: under `strict` the guest
    waits in its write for the same caller, and is cut then.
11. **The words of an error** are counted by their length, and cut to what a place has left (3,840 bytes).
12. **What is read late is not later.** Once the event ended, what its answer still has to read is at the
    position of the event's end, and "the next boundary" is the first one settled after the position was taken.
    Before, both were looked up when the answer's task came to it. After later events had written, a head could go
    while its body waited for their writes, and broke off if those never reached the bucket (found by the cell
    `trouble` of the kill test).

### The bound

```text
held by a process  <=  64 MiB                       (67,108,864 bytes)
held by an actor   <=  4 MiB, in 1,024 answers at most
one answer         <=  256 + 64 KiB of head + 1 MiB of body
```

"Held" is every byte that the host has taken from the guest for an answer and that the caller's side has not taken:
the head, frames that wait for the bucket, frames that wait for the caller, the words of errors, and 256 bytes for
each answer. Places of events that run are inside the 64 MiB: 4 MiB of it for 1,000 events at once.

Not in it, as in every class: the 64 KiB that the runtime keeps between the guest and the host for an open body (two
pieces of 32 KiB), what an actor that called has read of an answer (16 MiB for a call), and what the HTTP connection
has taken to write: up to about 0.4 MiB for a caller that reads slowly. Rule 10 does not see those bytes.

### Why nothing waits for good

Each line waits only for lines above it.

| | Who | Holds room | Waits for | Ends |
| --- | --- | --- | --- | --- |
| 1 | An upload, a reset's record | No | The bucket | Lands or fails within its budget |
| 2 | A caller that reads | No | Itself | Rule 10: 30 s for each piece |
| 3 | A held piece | Yes | 1, then 2 | With them. A failed upload frees all of its hold at once |
| 4 | An event that runs | Its place, and its pieces | Its guest; 1 for a flush; for a frame, room that is free now | Its time limit. Its pieces leave by 3 whether it gets more room or not |
| 5 | A wait for room: before an event, for a head, for the host's words | No | 3 and 4 | When they give back |
| 6 | An event that waits for another actor | No | That actor's 4, 5 and 6 | As in every mode |
| 7 | What waits for an actor's turn: its queue, a drain, a sleep, a move, a delete's reset | No | 4, 5, 6 of that actor; 1 | With them |

So whoever holds room waits for the bucket, for a caller's 30 s or for its own guest, and never for room or for an
actor. Room adds no new wait between two actors: lines 5 and 6 hold none. What is left in line 6 is what every mode
has: a call into its own chain is refused, and two chains that cross end at the caller's deadline.

The three orders that the rule is there for:

| Order | Without the rule |
| --- | --- |
| Many deletes at once, the room full of their answers | Each waits for room before its reset, and only the resets free room (rule 8) |
| A calls B, the room full of callers' places | B waits for a place that only the end of A's call frees (rule 6) |
| Many heads larger than their place | Each keeps its place and waits for the rest (rules 3 and 7) |

### What a caller sees

| When | What |
| --- | --- |
| No room before the event | A later answer, as behind a slow bucket today. The queue behind it answers `429` after 1,024 events |
| No room for a frame | The answer's body comes as fast as the bucket takes what is before it |
| A body behind a delete or an open transaction that finds no room | The host's error for an event that failed, or a body that breaks off |
| A body not taken within 30 s | A body that breaks off |
| An error of more than 3,840 bytes | Its first 3,840 bytes |

No new status. Lack of room never makes an answer "unknown", and never runs an event twice.

### What it shows

| Metric | Kind | Says |
| --- | --- | --- |
| `wasmkeep_gated_answer_bytes` | gauge | As today, and now never above 64 MiB |
| `wasmkeep_gated_room_bytes` | gauge | Room taken: what is held, and the places of events that run |
| `wasmkeep_gated_room_waits_total`, by `at` (`start`, `head`, `words`) | counter | Waits for room |
| `wasmkeep_gated_room_wait_seconds` | histogram | How long they took |
| `wasmkeep_gated_bodies_cut_total`, by `reason` (`reader`, `delete`, `transaction`) | counter | Bodies that broke off or were refused by rules 9 and 10 |

`wasmkeep_event_start_rule_wait_seconds` no longer has the wait for room in it.

### What changes for an app

- Nothing to set, and no stored form changes. The limits of the guide are now true.
- An alarm and a socket's message no longer wait for room themselves, only behind a request of the same actor that does.
- A head of more than 4 KiB can wait in `response-outparam.set` while the room is full. That counts against the
  event's time.
- A body written after `delete-self` must fit at once, and in 1 MiB. Today it stands until the time limit.
- A caller that takes nothing of a body for 30 s loses the rest. Today: 60 s to 120 s for one that stopped, and no
  end for one that takes a little.
- The words of an error are cut at 3,840 bytes.

### Its model

`sim/tests/madsim_gated_room.rs`: one process, twelve actors, a room of 40 units, and callers that read, write,
flush, trap, delete, run for a minute, call one actor or three, read slowly, through another node, stop reading or
leave, while the bucket stops for a minute and comes back. Alarms and drains run between. It is a model of the rule
and links nothing of the server.

It checks at every step that what the carriers hold, counted apart from the room's own books, is within the room;
that no piece leaves before the bucket has its commit or its reset; and that every request has its outcome once the
callers stop. Nothing in it gives up after a time but rule 10, so an order that stands still is found as one. It
asserts that 27 orders occurred, and that the room was full to its last unit.

| Broken on purpose | Found by |
| --- | --- |
| Room looked at after the answer is there (as built) | More held than the room: 67 of 40 |
| The wait for room at an event's end, before a delete's reset | A standstill |
| A call that keeps its place | A standstill |
| A head that keeps its place while it waits for more | A standstill |
| A body that waits for its reader without end | A standstill |

Not in it: a failed upload and a hold that ends (`madsim_gated` has them; they free room at once), transactions, an
event cut by its time limit, two chains of calls that cross, and that the end of a body needs room to be read.

### As built: the room

`replica/gate/room.rs` has the books (one lock for the actor's part and the process's, and one line of those who wait),
`actor/gated/answer.rs` what an event and its carrier share of one answer, `actor/gated/handed.rs` the body that the
caller reads, and `place_at_gate` in `actor/uploads.rs` the wait before an event. The rules are as written. What the
words above leave open, or say otherwise:

- **One line, and an actor that is full of its own does not stop the others in it.** Who waits for the room of its own
  actor is passed by other actors, never by its own. Who waits for the process's room stops everybody behind it, and a
  frame, or an answer that grows, finds no room while somebody waits for it.
- **An answer that is there may pass its own actor's next event.** That event can wait for it to end: at 1,024
  answers it did, and the answers, which need room to be read to their end, waited behind it for good. Found by the
  reading of this change. What they can still take is bounded, since their events are over.
- **The place before an event** costs one lock that is free, one addition and a comparison for each of the three
  limits. A small answer takes that lock some ten times until it is gone. An event of a class that is not gated has
  no part in it.
- **A frame needs 32 KiB of room before it is read,** since its size is not known before, and the end of a body is read
  in the same way. What it does not use goes back at once. So a small body can stand for a moment on a node that is
  full. A body that waits for its own event's end (rule 9) is the exception: its next piece is looked at without that
  room, and stays if it fits what is free.
- **Trailers** count as a frame does. They can be larger than 32 KiB: if that finds no room, the body breaks off.
- **The start functions of an actor** run before the event has its place. If one fails, the host's words for it wait for
  room in the mailbox, before the actor does anything else.
- **The words of an event that ended without a place** (it was in a call) stand in the line for one from its end on, in
  front of the actor's next event. While they wait they are in no sum: at most 3,840 bytes, once for each actor.
- **A wait before an event** ends also when the actor's hold ends, and at a clean stop's deadline. The event is then
  told as not run, and can be sent again. Its time limit has not started.
- **The answer of an event that called out after it answered** keeps what is held of it, and no place.
- **The limit of 64 KiB for a head** is the one of a head that the guest builds. One that it passes on from a request
  can be larger (88 KiB between nodes). It is counted as it is.

Tested on the code, beside the model: a room that is full under chains of calls that meet in one actor, deletes and
large heads (`tests/cluster/gated_room.rs`); transactions; every other way out; and each way in which an event, its
caller and its hold can end (`actor/gated_room_tests.rs`).

### Open

- The place of 4 KiB and the 30 s of rule 10 are guesses, as the other numbers of section 5 are.
- The 256 bytes for an answer are less than its task takes. A process can hold 262,144 answers of 256 bytes, and
  their tasks are then the larger part. Not measured.
- Rule 6 for a way out that is not a call to an actor costs an addition when it returns and nothing more while room
  is free. It is there because a request of the guest's own can reach an actor of the same node.
